"""Run the packaged operator in a real local Flink MiniCluster."""

import json
import os
import signal
import subprocess
import sys
from contextlib import suppress
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration


def run_job(command, root, *, timeout=90):
    proc = subprocess.Popen(
        command,
        cwd=root,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=os.name == "posix",
    )
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except BaseException:
        if os.name == "posix":
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
        elif proc.poll() is None:
            proc.kill()
        proc.communicate(timeout=10)
        raise
    return subprocess.CompletedProcess(command, proc.returncode, stdout, stderr)


def test_keyed_graph_job():
    pytest.importorskip("pyflink")
    root = Path(__file__).resolve().parents[1]
    result = run_job([sys.executable, str(root / "examples/graph_job.py")], root)
    assert result.returncode == 0, result.stdout + result.stderr
    lines = result.stdout.splitlines()
    for expected in ("alice:1", "bob:10", "alice:3"):
        assert expected in lines, result.stdout + result.stderr


def test_resume_job():
    """Resume two interrupted sessions from later events in the real Flink operator."""
    pytest.importorskip("pyflink")
    root = Path(__file__).resolve().parents[1]
    result = run_job([sys.executable, str(root / "examples/resume_job.py")], root)
    assert result.returncode == 0, result.stdout + result.stderr
    rows = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
    assert rows == [
        {
            "session_id": "alice",
            "status": "pending",
            "request": {"question": "Approve this amount?", "amount": 120},
        },
        {
            "session_id": "bob",
            "status": "pending",
            "request": {"question": "Approve this amount?", "amount": 80},
        },
        {"session_id": "bob", "status": "rejected", "amount": 80},
        {"session_id": "alice", "status": "approved", "amount": 120},
    ], result.stdout + result.stderr


def test_agent_demo_with_deterministic_model():
    """Exercise the real demo, tools and keyed memory without an external API."""
    pytest.importorskip("pyflink")
    pytest.importorskip("langchain_openai")
    root = Path(__file__).resolve().parents[1]
    script = r"""
import os
import runpy
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult

class Model(BaseChatModel):
    @property
    def _llm_type(self):
        return "test-shipping-model"
    def bind_tools(self, tools, **kwargs):
        return self
    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        last = messages[-1]
        if isinstance(last, ToolMessage):
            answer = AIMessage(content=last.content)
        elif "刚才" in last.content:
            humans = [m.content for m in messages if isinstance(m, HumanMessage)]
            assert "杭州" in humans[0], humans
            assert not any("上海" in m for m in humans), humans
            answer = AIMessage(content="你住杭州")
        else:
            city = "杭州" if "杭州" in last.content else "上海"
            answer = AIMessage(content="", tool_calls=[{
                "name": "shipping_fee", "args": {"city": city}, "id": "fee-call"
            }])
        return ChatResult(generations=[ChatGeneration(message=answer)])

os.environ["OPENAI_MODEL"] = "test-model"
os.environ["OPENAI_API_KEY"] = "test-api-key"
ns = runpy.run_path("examples/agent_job.py")
ns["build_agent"].__globals__["ChatOpenAI"] = lambda **kwargs: Model()
original_config = ns["main"].__globals__["Configuration"]
def test_config():
    config = original_config()
    config.set_string("restart-strategy.type", "none")
    return config
ns["main"].__globals__["Configuration"] = test_config
ns["main"]()
"""
    result = run_job([sys.executable, "-c", script], root)
    assert result.returncode == 0, result.stdout + result.stderr
    import json

    rows = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
    assert len(rows) == 3, result.stdout + result.stderr
    assert rows == [
        {"session_id": "alice", "answer": "杭州运费：8元"},
        {"session_id": "bob", "answer": "上海运费：12元"},
        {"session_id": "alice", "answer": "你住杭州"},
    ]


def test_latest_state_restores_from_flink_checkpoint_after_rescale(tmp_path):
    import json
    import os
    import signal
    import time

    pytest.importorskip("pyflink")
    if os.name != "posix":
        pytest.skip("Process group cleanup requires POSIX")
    root = Path(__file__).resolve().parents[1]
    source = tmp_path / "source"
    output = tmp_path / "output"
    checkpoints = tmp_path / "checkpoints"
    source.mkdir()
    (source / "first.jsonl").write_text(
        '{"id":"first","key":"alice","amount":1}\n{"id":"bob","key":"bob","amount":10}\n'
    )
    common = [
        sys.executable,
        str(root / "tests/restore_job.py"),
        source.as_uri(),
        output.as_uri(),
        checkpoints.as_uri(),
    ]

    def rows():
        return [
            json.loads(line)
            for path in output.rglob("part-*")
            if path.is_file()
            for line in path.read_text().splitlines()
            if line
        ]

    def wait_for_ids(proc, expected, log):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            assert proc.poll() is None, log.read_text()
            saved = rows()
            if expected.issubset({row["id"] for row in saved}):
                return saved
            time.sleep(0.1)
        pytest.fail(f"No committed output for {expected}: {log.read_text()}")

    def stop(proc):
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=10)

    first_log = tmp_path / "first.log"
    with first_log.open("w") as log:
        proc = subprocess.Popen(
            common, cwd=root, stdout=log, stderr=subprocess.STDOUT, start_new_session=True
        )
        try:
            wait_for_ids(proc, {"first", "bob"}, first_log)
            metadata = max(checkpoints.rglob("_metadata"), key=lambda p: p.stat().st_mtime)
            restore = metadata.parent.as_uri()
        finally:
            stop(proc)

    (source / "second.jsonl").write_text(
        '{"id":"second","key":"alice","amount":2}\n{"id":"bob-second","key":"bob","amount":5}\n'
    )
    second_log = tmp_path / "second.log"
    with second_log.open("w") as log:
        proc = subprocess.Popen(
            common + ["--restore", restore, "--parallelism", "2"],
            cwd=root,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            saved = wait_for_ids(proc, {"second", "bob-second"}, second_log)
            by_id = {row["id"]: row["total"] for row in saved}
            assert by_id == {"first": 1, "bob": 10, "second": 3, "bob-second": 15}
            assert len(saved) == 4
        finally:
            stop(proc)
