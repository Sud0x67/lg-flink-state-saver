# lg-flink-state-saver

将 LangGraph / LangChain Agent 的 checkpoint 保存到 **Flink 托管 keyed state**。
无需另设数据库；状态随 Flink checkpoint / savepoint 一起恢复、重分配。
从 `langgraph4flink_examples` 中抽取，提供通用 saver 和一个开箱即用的 PyFlink 算子。

## 安装

发布到 PyPI 后：

```bash
pip install 'lg-flink-state-saver[flink,agent]'
```

已经有 PyFlink 环境时可安装基础包，Agent 依赖按需添加。
本地开发和运行示例（当前版本尚需完成 PyPI 发布）：

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e '.[flink,agent,dev]'
```

已验证 Python 3.11、Java 21、PyFlink 2.2.1、LangGraph 1.2.25、
langgraph-checkpoint 4.3.2、LangChain 1.5.2。`apache-flink` 是可选依赖，
基础包导入不启动 JVM。依赖范围内的其他版本尚未逐一验证。

## 一个 Agent 就是一个算子

```python
from langchain.agents import create_agent
from langchain_openai import ChatOpenAI
from lg_flink_state_saver import LangGraphProcessFunction


def build_agent(saver):
    return create_agent(
        ChatOpenAI(model="your-model"),
        tools=[],
        checkpointer=saver,
    )


# records 中每条记录包含 session_id 和 text；同一 session_id 保留对话历史。
result = (
    records.key_by(lambda r: r["session_id"])
    .process(
        LangGraphProcessFunction(
            build_agent,
            input_mapper=lambda r: {"messages": [{"role": "user", "content": r["text"]}]},
            output_mapper=lambda r, s: s["messages"][-1].content,
        )
    )
    .uid("my-agent-v1")
)
```

`graph_factory(saver)` 在 worker 的 `open()` 中执行一次；在其中创建模型客户端，
并将 `saver` 传给 `create_agent(checkpointer=...)` 或 `builder.compile(checkpointer=...)`。
`input_mapper(value)` 转换输入，`output_mapper(value, result)` 转换输出，均可省略。
默认输入直接传给 graph，默认输出为 graph 的结果。声明 `output_type` 时需与输出匹配。
Flink key 必须为非空字符串，并与一个 LangGraph `thread_id` 一一对应。

## 极简完整 demo

[`examples/agent_job.py`](examples/agent_job.py) 是一个完整的 PyFlink 作业：
内存 Source → `key_by(session_id)` → Agent 调用运费工具 → Print Sink。
Alice 和 Bob 的会话交错输入，Alice 的下一轮对话能够读取自己的城市。

```bash
cp .env.example .env
# 编辑 .env，填写真实 API key、模型名称和可选的兼容服务地址
python examples/agent_job.py
```

项目根目录的 `.env` 配置示例：

```dotenv
OPENAI_API_KEY=你的真实API_KEY
OPENAI_MODEL=你的模型名称
# OpenAI 兼容服务填写此项；使用官方服务时可省略
OPENAI_BASE_URL=https://your-endpoint/v1
```

作业自动加载项目根目录的 `.env`，从其他工作目录启动也可定位；已有环境变量优先。
无需手动 `export`，也无需修改代码。缺少 key 或模型名时会在启动 JVM 前提示。
模型需要支持 tool calling；每次请求超时 60 秒，最多重试 2 次。
这里的回答和工具选择由真实模型完成，运费工具查询 demo 内置的本地费率表。
`.env` 已被 Git 忽略，不会进入分发包。集群部署时需把依赖和环境变量提供给
每个 Python worker；提交机器上的 `.env` 不会自动分发到远端节点。

不需要模型和 API key 的 LangGraph 验证作业：

```bash
python examples/graph_job.py
```

输出包含 `alice:1`、`bob:10`、`alice:3`，展示按 key 隔离和跨输入累加。
示例使用 bounded Source，在本地 MiniCluster 执行并退出；Print Sink 不提供事务输出。
示例开启 checkpoint，但短作业可能在首次 checkpoint 前结束，不代表已产生可恢复快照。

## 在现有 KeyedProcessFunction 中使用

```python
from lg_flink_state_saver import FlinkStateSaver

# open(runtime_context) 中：
self.saver = FlinkStateSaver.from_runtime_context(runtime_context)
self.graph = builder.compile(checkpointer=self.saver)

# process_element(value, ctx) 中：
result = self.saver.invoke(self.graph, graph_input, thread_id=ctx.get_current_key())

# close() 中：
self.saver.close()
```

`invoke()` 自动绑定当前 key 并使用 `durability="sync"`。可以通过 `config=`
传递递归限制、metadata、checkpoint namespace 或 checkpoint id。
高级用法是 `saver.bind(thread_id)` 后用 `saver.run(lambda: ...)` 包围所有 graph / saver
操作，包括读取历史、`get_state()`、人工中断后的 `Command(resume=...)`。
如果要消费 `graph.stream()` 或 `saver.list()`，应在 `run()` 的回调内完整消费迭代器。
回调必须等待自己启动的所有子任务结束。

状态支持 channel version 增量 blob、pending writes 幂等、并行节点、子图 namespace、
历史查询、分支、interrupt/resume。默认 JsonPlus 序列化器禁用任意模块反序列化；
自定义类型或加密可通过 `serde=` 显式传入序列化器。

## 恢复与边界

- 必须在 `key_by()` 之后使用，一个 saver 实例属于一个算子 worker。
  包内部将 graph 放在工作线程运行，由算子线程同步服务所有 Flink state 访问。
- 使用同步 `invoke()`；没有实现异步 saver 接口，也不支持在多个输入间并发调用同一 saver。
- 生产环境配置持久化 checkpoint storage、重启策略和可恢复 Source / Sink；
  保持算子 UID、key 规则、`state_prefix` 和 max parallelism 兼容，按 Flink 的方式从
  checkpoint / savepoint 恢复。恢复分区状态由 Flink 完成。
- Flink checkpoint 一致性不代表 LLM / 工具副作用 exactly-once。
  Flink 恢复后可能重新调用模型或工具；有外部写入的工具需自行设计幂等键。
- 默认保留整个 key 的 checkpoint 历史，没有自动压缩或 TTL；长期会话需主动限制消息历史。
  不要对各个 MapState row 单独设置 TTL：新 checkpoint 可能引用旧 blob。
  在当前 key 的算子线程调用 `saver.clear_key()` 可清除该 key 的全部历史。
  通用算子中如需过期策略，可继承后在 processing-time timer 中整 key 清理。
- 当前存储布局为 `lg-flink-v1-*`，不保证与原示例仓库 `langgraph-*-v2` 状态直接兼容；
  替换既有作业前需另行设计状态迁移。

## 开发与发布

```bash
pytest -m 'not integration'
ruff check .
ruff format --check .
# 需要 PyFlink + Java，实际启动 JVM：
pytest -m integration
python -m build
python -m twine check dist/*
```

发布设置和命令见 [RELEASING.md](RELEASING.md)。

参考：[LangGraph checkpointer 接口](https://reference.langchain.com/python/langgraph/checkpoints)、
[PyFlink keyed MapState](https://nightlies.apache.org/flink/flink-docs-release-2.2/api/python/reference/pyflink.datastream/api/pyflink.datastream.functions.RuntimeContext.get_map_state.html)。
