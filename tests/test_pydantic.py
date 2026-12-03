"""Pydantic 2 state recovery with explicit serializer trust boundaries."""

from typing import TypedDict

import pytest
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from tests.state_backend import make_saver


class Profile(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    city: str = Field(min_length=1)
    visits: int = Field(ge=0)


class ProfileState(TypedDict):
    profile: Profile


def test_pydantic_model_survives_checkpoint_restore_with_explicit_allowlist():
    serde = JsonPlusSerializer(allowed_msgpack_modules=[(__name__, "Profile")])
    saver, storage = make_saver(serde=serde)
    builder = StateGraph(ProfileState)
    builder.add_node(
        "visit",
        lambda state: {
            "profile": Profile.model_validate(
                {
                    **state["profile"].model_dump(),
                    "visits": state["profile"].visits + 1,
                }
            ),
        },
    )
    builder.add_edge(START, "visit")
    builder.add_edge("visit", END)
    try:
        graph = builder.compile(checkpointer=saver)
        result = saver.invoke(
            graph,
            {"profile": Profile(city="杭州", visits=0)},
            thread_id="a",
        )
        assert result["profile"] == Profile(city="杭州", visits=1)
        restored, _ = make_saver(snapshot=storage.snapshot(), serde=serde)
        try:
            config = {"configurable": {"thread_id": "a"}}
            state = restored.run(lambda: builder.compile(checkpointer=restored).get_state(config))
            assert isinstance(state.values["profile"], Profile)
            assert state.values["profile"].model_dump() == {"city": "杭州", "visits": 1}
        finally:
            restored.close()
    finally:
        saver.close()


def test_default_serializer_does_not_reconstruct_untrusted_pydantic_classes():
    saver, _ = make_saver()
    try:
        saver._write("blobs", "profile", Profile(city="杭州", visits=1))
        restored = saver._read("blobs", "profile")
        assert isinstance(restored, dict)
        assert Profile.model_validate(restored).visits == 1
    finally:
        saver.close()


@pytest.mark.parametrize("arguments", [{"city": "   "}, {"city": 123}, {"city": "杭州", "fee": 0}])
def test_shipping_tool_rejects_invalid_model_arguments(arguments):
    import runpy
    from pathlib import Path

    pytest.importorskip("langchain_openai")
    pytest.importorskip("pyflink")
    namespace = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples/agent_job.py"))
    with pytest.raises(ValidationError):
        namespace["shipping_fee"].invoke(arguments)


def test_shipping_tool_uses_normalized_city():
    import runpy
    from pathlib import Path

    pytest.importorskip("langchain_openai")
    pytest.importorskip("pyflink")
    namespace = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples/agent_job.py"))
    assert namespace["shipping_fee"].invoke({"city": "  杭州  "}) == "杭州运费：8元"
