"""Real LangChain create_agent and tool execution, with a deterministic model."""

import pytest

pytest.importorskip("langchain")

from langchain.agents import create_agent
from langchain.tools import tool
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from tests.state_backend import make_saver


class Model(FakeMessagesListChatModel):
    def bind_tools(self, tools, **kwargs):
        return self


def test_tool_call_and_agent_messages_survive_restore():
    calls = []

    @tool
    def fee(city: str) -> str:
        """Look up a shipping fee."""
        calls.append(city)
        return "8 yuan"

    model = Model(
        responses=[
            AIMessage(
                content="", tool_calls=[{"name": "fee", "args": {"city": "Hangzhou"}, "id": "1"}]
            ),
            AIMessage(content="Hangzhou costs 8 yuan"),
        ]
    )
    saver, storage = make_saver()
    try:
        agent = create_agent(model, tools=[fee], checkpointer=saver)
        result = saver.invoke(
            agent, {"messages": [HumanMessage(content="I live in Hangzhou")]}, thread_id="a"
        )
        assert calls == ["Hangzhou"]
        assert any(isinstance(m, ToolMessage) and m.content == "8 yuan" for m in result["messages"])
        restored, _ = make_saver(snapshot=storage.snapshot())
        try:
            next_agent = create_agent(
                Model(responses=[AIMessage(content="You live in Hangzhou")]),
                tools=[fee],
                checkpointer=restored,
            )
            result = restored.invoke(
                next_agent, {"messages": [HumanMessage(content="Where do I live?")]}, thread_id="a"
            )
            assert result["messages"][0].content == "I live in Hangzhou"
            assert result["messages"][-1].content == "You live in Hangzhou"
            assert len(result["messages"]) == 6
        finally:
            restored.close()
    finally:
        saver.close()
