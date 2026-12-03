"""Run the packaged operator in a real local Flink MiniCluster."""

import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration


def test_keyed_graph_job():
    pytest.importorskip("pyflink")
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, str(root / "examples/graph_job.py")],
        cwd=root,
        check=False,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    lines = result.stdout.splitlines()
    for expected in ("alice:1", "bob:10", "alice:3"):
        assert expected in lines, result.stdout + result.stderr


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
ns["main"]()
"""
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=root,
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    import json

    rows = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
    assert len(rows) == 3, result.stdout + result.stderr
    assert rows == [
        {"session_id": "alice", "answer": "杭州运费：8元"},
        {"session_id": "bob", "answer": "上海运费：12元"},
        {"session_id": "alice", "answer": "你住杭州"},
    ]
