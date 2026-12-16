# lg-flink-state-saver

[English](README.en.md) | 简体中文

在 PyFlink 算子中运行 LangGraph 图和 LangChain Agent，将它们的状态保存到
Flink 托管的 keyed state。无需额外的 checkpoint 数据库；Agent 状态随 Flink
checkpoint / savepoint 一起恢复，并在调整并行度时重新分配。

本项目提供两个入口：

- `LangGraphProcessFunction`：将图或 Agent 包装成 PyFlink 算子。
- `FlinkStateSaver`：在已有的 keyed 算子中接入 LangGraph checkpoint。

## FlinkStateSaver 如何工作

以 Alice 的一条消息为例。`key_by` 按 `session_id` 分组，算子用当前 Flink key
作为 LangGraph 的 `thread_id`。图通过 `FlinkStateSaver` 读取并更新这个会话的状态。

```mermaid
sequenceDiagram
    participant Op as PyFlink 算子
    participant Graph as LangGraph 图或 Agent
    participant Saver as FlinkStateSaver
    participant State as Flink keyed state
    Op->>Saver: invoke，thread_id = alice
    Saver->>Graph: 运行图，使用同步持久化
    Graph->>Saver: get_tuple，读取最新 checkpoint
    Saver->>State: 读取 Alice 的状态
    State-->>Saver: 已保存的数据（首次调用为空）
    Saver-->>Graph: checkpoint 和待处理的写入（如有）
    loop 图执行期间
        Graph->>Saver: put / put_writes，保存图的进度
        Saver->>State: 通过算子线程写入 Alice 的状态
    end
    Graph-->>Saver: 返回结果或中断请求
    Saver->>State: 保留最新 checkpoint 及恢复所需的数据
    Saver-->>Op: 返回结果，由算子发往下游
```

Alice 的下一条消息会读到这次保存的进度，Bob 的消息会读取 Bob 自己的状态。
Flink 为作业创建 checkpoint 或 savepoint 时，会将这些 keyed state 一起纳入快照。
作业从快照恢复后，saver 就能读到快照中各会话的进度。

## 快速开始

本地示例需要 Python 3.11 和 Java。已验证的组合为 Java 21、PyFlink 2.2.1、
LangGraph 1.2.25、langgraph-checkpoint 4.3.2 和 LangChain 1.5.2。

```bash
git clone https://github.com/Sud0x67/lg-flink-state-saver.git
cd lg-flink-state-saver
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e '.[flink,agent,dev]'
```

也可以使用 uv：

```bash
uv sync --locked --python 3.11 --extra flink --extra agent --extra dev
```

仓库包含 `uv.lock`，用于复现示例和开发环境的依赖版本；`--locked` 会检查锁文件与
`pyproject.toml` 是否一致。通过 pip 安装本包时，依赖范围仍由 `pyproject.toml` 声明。

使用 uv 时，将下面的 `python`、`pytest` 等命令写为 `uv run python`、`uv run pytest`。

无需模型和 API key 的示例：

```bash
python examples/graph_job.py
```

输出包含 `alice:1`、`bob:10`、`alice:3`，展示不同 key 之间的状态隔离和同一 key 的累加。

## 暂停与恢复执行

[Resume 示例](examples/resume_job.py) 演示审批流程，无需模型或 API key：

```bash
python examples/resume_job.py
```

Alice、Bob 分别提交金额为 120、80 的申请。图在 `interrupt()` 处保存状态并返回待审批
请求，算子继续处理后续事件。Bob 的拒绝事件和 Alice 的批准事件通过
`Command(resume=False)`、`Command(resume=True)` 恢复各自的图：

```json
{"session_id": "alice", "status": "pending", "request": {"question": "Approve this amount?", "amount": 120}}
{"session_id": "bob", "status": "pending", "request": {"question": "Approve this amount?", "amount": 80}}
{"session_id": "bob", "status": "rejected", "amount": 80}
{"session_id": "alice", "status": "approved", "amount": 120}
```

`input_mapper` 将 `submit` 事件转换为初始状态，将 `resume` 事件转换为 `Command`。
恢复事件必须使用原申请的 `session_id`，它经 `key_by()` 对应到同一个 `thread_id`。
默认的 latest 清理会保留暂停任务恢复所需的状态。

示例用内存 Source 模拟审批事件；实际作业可从 Kafka 等来源接收人工审批结果。
恢复时，暂停的节点会从头执行，`interrupt()` 返回传入的 resume 值；
因此不要在它之前放置不可重复的副作用。这个示例展示业务流程的暂停与恢复，
Flink 故障后的作业恢复仍需配置持久化 checkpoint 和可恢复的 Source / Sink。

## 连接真实模型

[Agent 示例](examples/agent_job.py) 使用支持 tool calling 的真实模型，查询本地运费表，
并记住用户所在的城市。完整作业为：内存 Source → 按会话分组 → Agent 算子 → Print Sink。

首次使用时，复制配置模板；已有 `.env` 时直接编辑，避免覆盖：

```bash
cp -n .env.example .env
```

在项目根目录的 `.env` 中填写：

```dotenv
OPENAI_API_KEY=your-api-key
OPENAI_MODEL=your-model-name
# 使用 OpenAI 兼容服务时填写；使用官方服务时可省略
# OPENAI_BASE_URL=https://your-endpoint/v1
```

```bash
python examples/agent_job.py
```

示例自动读取项目根目录的 `.env`，不依赖启动时的工作目录；已有环境变量优先。

Alice 和 Bob 交错输入，输出形式如下，具体措辞由模型决定：

```json
{"session_id": "alice", "answer": "杭州运费为8元。"}
{"session_id": "bob", "answer": "上海运费为12元。"}
{"session_id": "alice", "answer": "您刚才说住在杭州。"}
```

## 将 Agent 用作算子

已有 `records` 流，每条记录包含 `session_id` 和 `text` 时：

```python
from langchain.agents import create_agent
from langchain_openai import ChatOpenAI
from pyflink.common import Types

from lg_flink_state_saver import LangGraphProcessFunction


def build_agent(saver):
    return create_agent(
        ChatOpenAI(model="your-model"),
        tools=[],
        checkpointer=saver,
    )


result = (
    records.key_by(lambda r: r["session_id"], key_type=Types.STRING())
    .process(
        LangGraphProcessFunction(
            build_agent,
            input_mapper=lambda r: {"messages": [{"role": "user", "content": r["text"]}]},
            output_mapper=lambda r, s: s["messages"][-1].content,
        ),
        output_type=Types.STRING(),
    )
    .uid("my-agent-v1")
)
```

`build_agent(saver)` 在每个 worker 的 `open()` 中执行一次。在这里创建模型客户端，
并将传入的 saver 交给 `create_agent(checkpointer=...)` 或 `builder.compile(checkpointer=...)`。
工厂函数和 mapper 必须能被序列化。

`input_mapper(value)` 和 `output_mapper(value, result)` 均可省略，默认直接传入原始输入、
返回完整图结果。`output_type` 必须与实际输出匹配。Flink key 必须是非空字符串，
每个 key 对应一个 LangGraph `thread_id`。

## 接入已有算子

在自定义 `KeyedProcessFunction` 的生命周期中使用 saver：

```python
from lg_flink_state_saver import FlinkStateSaver

# open(runtime_context)
self.saver = FlinkStateSaver.from_runtime_context(runtime_context)
self.graph = builder.compile(checkpointer=self.saver)

# process_element(value, ctx)
result = self.saver.invoke(self.graph, graph_input, thread_id=ctx.get_current_key())

# close()
self.saver.close()
```

`invoke()` 自动绑定当前 key，并使用 `durability="sync"`，确保持久化写入完成后才返回。
可通过 `config=` 传入 metadata 和递归限制。顶层 `invoke()` 只接受默认的空
`checkpoint_ns`，子图的 namespace 由 LangGraph 管理。请用不同的 Flink key 隔离会话。
如果显式指定 `checkpoint_id`，必须是当前会话最新的根 checkpoint ID。

需要检查保留的 checkpoint 或使用其他图接口时，先 `saver.bind(thread_id)`，
再将操作放在 `saver.run(lambda: ...)` 中。`graph.stream()`、`saver.list()` 等迭代器
必须在回调内完整消费；回调返回前必须等待其创建的子任务结束。

支持增量 channel blob、幂等 pending writes、并行节点、子图 namespace 和 interrupt/resume。
默认使用限制自定义类型反序列化的 `JsonPlusSerializer`；
需要自定义类型或加密时，可通过 `serde=` 传入合适的序列化器。

## 默认只保留最新可恢复状态

`LangGraphProcessFunction` 和 `saver.invoke()` 默认采用 latest 策略，无需额外配置：

1. 使用同步持久化执行 graph。
2. 正常返回后，在当前 key 的算子线程执行 `prune(strategy="keep_latest")`。
3. 保留最新 checkpoint 及其需要的 blob、pending writes 和索引，回收无引用数据。

普通 v4 checkpoint 每个存活 namespace 保留一个最新记录；已完成的临时子图 namespace
随其调用历史一并回收，`checkpointer=True` 的持久子图保留当前状态。
中断中的子图可继续恢复。`DeltaChannel` 保留回放到最近快照所需的祖先和 writes，
因此 latest 不保证底层始终只有一条记录。旧版 checkpoint 也可能需要保留直接父记录。
无法确认归属的导入子图数据会保守保留；未知的跨语言增量格式保留整条依赖链。

执行抛出异常时不会自动裁剪，成功节点的 pending writes 可供恢复后重试。
清理前会检查保留记录引用的 blob 和 writes；状态后端错误会向调用方传播，应由 Flink 恢复。
已清理的 checkpoint 不支持历史回放或分支，`list()` 仅能查看保留的恢复记录。

使用底层 `put()` / `run()` 自行编排时，不会自动触发裁剪。在图操作完全结束后，
于当前 key 的算子线程上显式调用；`prune()` 必须放在 `run()` 外部：

```python
saver.prune([thread_id], strategy="keep_latest")
# 业务明确结束整个会话时：
saver.prune([thread_id], strategy="delete")
```

一个 saver 只能访问当前绑定的 Flink key，不能在一次调用中清理其他 key。
每次裁剪扫描当前 key 的状态条目；首次处理已有大量历史的 key 时，需预留相应开销。
latest 限制历史版本的积累，不会截短最新消息内容；消息仍需按业务需要裁剪或摘要。
清理作用于当前托管状态，已有的 Flink checkpoint / savepoint 仍由其快照保留策略管理。

## Pydantic 2 与类型检查

Agent 示例使用 Pydantic 2 的 `ConfigDict` 和 `StringConstraints` 校验工具参数：
城市名去除首尾空格后不能为空，且不接受数字或额外字段。

自定义 `BaseModel` 放入 checkpoint 时，默认序列化器会将未授权的类型恢复为字典。
需要保留模型类型时，必须显式允许对应的类，并在恢复时使用相同配置：

```python
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from my_app.models import Profile

serde = JsonPlusSerializer(allowed_msgpack_modules=[(Profile.__module__, Profile.__name__)])
saver = FlinkStateSaver.from_runtime_context(runtime_context, serde=serde)
```

数据进入图之前使用 `Profile.model_validate(...)` 校验，导出使用 `model_dump()`；
checkpoint 恢复不应替代输入校验。仅允许自己信任且可在 worker 中导入的模型类。

包内公开接口提供类型标注，并随 wheel 分发 `py.typed`。
Ruff 检查命名、导入、类型标注和 PEP 257 文档字符串；Mypy 检查包内代码。
外部库缺失的类型信息以及任意图输入、输出和 channel 值保留动态类型。

## 恢复与使用边界

- 必须用于 `key_by()` 后的流。每个 saver 属于一个算子 worker，同一实例不支持跨输入并发调用。
  图运行在工作线程上，Flink 状态读写由算子线程执行。目前仅支持同步接口。
- 生产作业需配置持久化 checkpoint storage、重启策略，以及可恢复的 Source 和 Sink。
  恢复时保持算子 UID、key 规则、`state_prefix` 和 max parallelism 兼容。
- LLM 调用和工具副作用不属于 Flink 的事务。恢复可能重新调用模型或工具；
  对外部系统执行写入的工具应自行保证幂等。
- 默认由 `invoke()` 清理旧历史；Flink 原生 TTL 保持关闭。
  会话到期由应用自行判断，在当前 key 的算子线程调用 `saver.clear_key()` 清除全部 saver 状态。
- 不要给单独的 MapState 条目配置 TTL：新 checkpoint 可能仍引用旧 blob。
  需要超时清理时，在自定义算子的 timer 中按整个 key 清除状态。
- 示例使用有界 Source，在 MiniCluster 上运行后退出。Print Sink 不提供事务输出；
  短作业也可能在第一次 checkpoint 前结束，不能据此验证故障恢复。
- 当前状态名使用 `lg-flink-v1-*`，与原示例的 `langgraph-*-v2` 不直接兼容。
  替换已有作业需要单独规划状态迁移。

## 安装选项与发布

从 PyPI 安装：

```bash
pip install 'lg-flink-state-saver[flink,agent]'
```

基础包包含 LangGraph 和 saver；`flink` 增加 PyFlink，`agent` 增加 LangChain、
langchain-openai 和 python-dotenv，`dev` 增加测试及打包工具。
已有兼容 PyFlink 环境时无需再选择 `flink`。导入基础 saver 不会启动 JVM。

```bash
pytest -m 'not integration'
pytest -m integration  # 需要 PyFlink 和 Java，实际启动 JVM；不调用外部模型
ruff check .
ruff format --check .
mypy
python -m build
python -m twine check --strict dist/*
```

参考：[LangGraph checkpoint 接口](https://reference.langchain.com/python/langgraph/checkpoints)、
[PyFlink keyed MapState](https://nightlies.apache.org/flink/flink-docs-release-2.2/api/python/reference/pyflink.datastream/api/pyflink.datastream.functions.RuntimeContext.get_map_state.html)。
