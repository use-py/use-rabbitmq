---
name: use-rabbitmq
description: "当需要用 use-rabbitmq 连接 RabbitMQ、发送到队列、声明队列、创建多 channel、用装饰器启动后台消费者，或排查重连/确认/资源清理问题时使用；覆盖 RabbitMQStore、useRabbitMQ、RabbitListener、useRabbitListener 的真实 API 与常见坑。"
---

<!-- 可复用模板：保留下面 10 个二级标题，替换包名、版本、API 事实与示例即可。 -->

# use-rabbitmq

基准版本：**use-rabbitmq 0.3.2**（2026-12-17 的 `main` 声明 0.3.2）。Python 下限 **3.11**。
本文件以仓库 `src/use_rabbitmq/__init__.py`、`pyproject.toml`、`tests/` 和 README 为准。包只提供同步 AMQPStorm 集成；下文默认不依赖真实 broker，涉及 broker 的示例需先完成队列和凭据准备。

## When to use / When not to use

**适合使用：**

- Python 3.11+ 应用需要同步连接 RabbitMQ，并向队列发送 `str` 或 `bytes` 消息。
- 需要先 passive 检查队列、缺失时再按 `durable=True` 创建队列。
- 需要 publisher confirm、自动重连、发送重试、多 channel 或基于环境变量的默认配置。
- 需要 daemon 后台线程持续消费队列，并用上下文管理器或 `shutdown()` 统一清理资源。

**不适合使用：**

- asyncio/FastAPI 事件循环中的原生异步消费：包没有 async API；消费者运行在同步 daemon 线程。
- exchange/fanout/topic 路由拓扑：`send(queue_name=...)` 通过空 exchange 发送到队列，不提供 exchange 声明、绑定或 routing-key 抽象。
- 需要 outbox、死信策略、RPC helper、消息批处理、consumer group 或高级队列框架：这些能力不在本包中。
- 同一个 `RabbitMQStore` 要连接多个 broker：一个实例对应一个连接参数集；不同 broker 用不同实例。
- 需要非阻塞优雅停机的长期服务：消费者是 daemon 线程，停机时必须显式 `stop_listener()`/`shutdown()` 并等待线程结束。

## Install & prerequisites

```bash
# shell：按需选一个安装命令
pip install use-rabbitmq
poetry add use-rabbitmq
```

预期：`importlib.metadata.version("use-rabbitmq")` 显示 `0.3.2`。包没有 extras；唯一运行时依赖是 `amqpstorm>=2.10.8,<3.0.0`。

| 依赖 | 版本约束 | 用途 |
| --- | --- | --- |
| Python | `>=3.11,<4.0` | 当前包元数据下限和上限 |
| `amqpstorm` | `>=2.10.8,<3.0.0` | RabbitMQ/AMQP 0-9-1 客户端 |
| `pytest` | 仅仓库测试需要 | 运行 `tests/` |

前置条件：

- RabbitMQ 服务可连接；本包不会自动启动 broker。
- 发送前声明目标队列。`send()` 只负责 `basic.publish`，不会声明队列。
- 消费者回调接收 `amqpstorm.Message`；默认 `no_ack=False`，处理成功后调用 `message.ack()`。
- 环境变量只在构造 `RabbitMQStore` 时读取：`RABBITMQ_HOST`、`RABBITMQ_PORT`、`RABBITMQ_USERNAME`、`RABBITMQ_PASSWORD`。

## Quick start

```python
# file: quickstart.py
import os

from use_rabbitmq import RabbitMQStore

with RabbitMQStore(
    host="localhost",
    port=5672,
    username="app",
    password=os.environ["RABBITMQ_PASSWORD"],
    client_name="orders-worker",
) as mq:
    mq.declare_queue("orders", durable=True)
    sent = mq.send(queue_name="orders", message='{"id": 1}')
    count = mq.get_message_counts("orders")
    print(sent, count)

# 退出 with 时自动调用 shutdown()，关闭所有 channel 和连接。
```

预期：消息原样返回；队列中至少有 1 条消息；上下文退出后连接关闭。该示例需要真实 broker。

不连接 broker 时可以验证构造结果：

```python
# file: constructor_only.py
from use_rabbitmq import RabbitMQStore

mq = RabbitMQStore(
    host="rabbit.internal",
    port=5673,
    username="svc-rabbitmq",
    password="replace-me",
    client_name="orders-worker",
    virtual_host="/orders",
)

assert mq.parameters["hostname"] == "rabbit.internal"
assert mq.parameters["port"] == 5673
assert mq.parameters["username"] == "svc-rabbitmq"
assert mq.parameters["password"] == "replace-me"
assert mq.parameters["virtual_host"] == "/orders"
assert mq.parameters["client_properties"]["connection_name"] == "orders-worker"
assert mq.confirm_delivery is True
```

构造器不会连接 broker。`host` 映射到 AMQPStorm 的 `hostname`，`client_name` 映射到 `client_properties.connection_name`；其余 `kwargs` 原样加入 `Connection` 参数。

## Decorator

实例装饰器签名是 `store.listener(queue_name, no_ack=False, **kwargs)`。`RabbitListener(store, *, queue_name, no_ack=False, **kwargs)` 和 `useRabbitListener` 是等价的顶层包装。`kwargs` 会传给 `start_consuming()`，常用 `prefetch=10`；`no_ack` 会单独传给 `basic.consume()`。

装饰器先同步调用 `declare_queue(queue_name)`，然后把同步回调放进 daemon `threading.Thread`。装饰后的对象不是原回调，而是 `Thread`。

```python
# file: listener.py
import time

from use_rabbitmq import RabbitListener, RabbitMQStore, useRabbitMQ

store = useRabbitMQ(
    host="localhost",
    username="app",
    password="replace-me",
    client_name="event-consumer",
)


@RabbitListener(store, queue_name="events", prefetch=10)
def handle_event(message):
    print(message.body)
    message.ack()

try:
    while True:
        time.sleep(1)
finally:
    store.stop_listener("events")
    store.shutdown()
    handle_event.join(timeout=5)
```

等价实例写法是 `@store.listener("events", prefetch=10)`。不要把 `handle_event` 当普通函数调用；它已经是 listener thread。

顶层别名检查：

```python
# file: aliases.py
from use_rabbitmq import RabbitListener, RabbitMQStore, useRabbitListener, useRabbitMQ

assert useRabbitMQ is RabbitMQStore
assert useRabbitListener is RabbitListener
```

## FastAPI

本包没有 FastAPI 集成或 async 消费接口。在 FastAPI 中可继续使用同步 daemon listener，但要把它绑定到应用生命周期，而不是在路由内反复创建：

```python
# file: fastapi_app.py
from contextlib import asynccontextmanager

from fastapi import FastAPI

from use_rabbitmq import RabbitMQStore

store = RabbitMQStore(
    host="localhost",
    username="app",
    password="replace-me",
    client_name="fastapi-consumer",
)
listener_thread = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global listener_thread

    @store.listener("events", prefetch=10)
    def handle_event(message):
        print(message.body)
        message.ack()

    listener_thread = handle_event
    yield
    store.stop_listener("events")
    store.shutdown()
    if listener_thread is not None:
        listener_thread.join(timeout=5)


app = FastAPI(lifespan=lifespan)
```

边界：

- 回调是同步函数，运行在 daemon 线程；不要直接使用 `await`，也不要在事件循环线程里调用 `start_consuming()`。
- 上面装饰器执行时会立即连接并声明队列。延迟到 lifespan 中执行可避免应用导入阶段要求 broker 可用。
- 只需要 FastAPI 发布消息时，可在 lifespan 中持有 `RabbitMQStore`，在同步路由或线程池中调用 `mq.send(...)`；包不会管理 HTTP response 缓存或依赖注入。

## Backend choices

本包没有 backend/plugin 抽象。选择点是连接参数、channel 生命周期和队列拓扑：

| 场景 | 选择 | 说明 |
| --- | --- | --- |
| 一个进程连接一个 broker | 一个 `RabbitMQStore` | 属性懒连接；所有 channel 共用同一个 `amqpstorm.Connection`。 |
| publisher/consumer 并发 | `create_channel()` 或多实例 | `send()`、`declare_queue()`、`flush_queue()`、`get_message_counts()`、`start_consuming()` 都接受 `channel_id`；`listener()` 总是用默认 channel。 |
| 需要单独管理 channel | `create_channel()/get_channel()/close_channel()/list_channels()` | `get_channel(None)` 返回默认 channel；closed channel 会自动重建。 |
| 直连队列 | `send(queue_name=...)` | 使用空 exchange 和 `routing_key=queue_name`。 |
| 队列不存在也要创建 | `declare_queue("orders", durable=True)` | 先 passive declare；404 后用同一调用参数重新 active declare。 |
| 需要 publisher confirm | 保持 `confirm_delivery=True` | 每个新建 channel 都调用 `confirm_deliveries()`。 |
| asyncio 应用 | 外部任务/线程桥接 | 包没有 async API；FastAPI 只能持有同步对象或自行桥接。 |

```python
# file: channels.py
from unittest.mock import Mock, patch

from use_rabbitmq import RabbitMQStore


def main() -> None:
    with patch("use_rabbitmq.amqpstorm.Connection") as connection_cls:
        connection = Mock()
        connection.is_open = True
        channel = Mock()
        channel.is_open = True
        connection.channel.return_value = channel
        connection_cls.return_value = connection

        mq = RabbitMQStore(client_name="channel-demo")
        channel_id = mq.create_channel()

        assert mq.get_channel(channel_id) is channel
        assert mq.list_channels() == {channel_id: True}
        mq.close_channel(channel_id)
        assert mq.list_channels() == {}


if __name__ == "__main__":
    main()
```

这个示例用可注入测试替身验证多 channel 管理的本地逻辑，不需要 broker。

## Configuration matrix

| 位置 | 参数 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `RabbitMQStore(...)` | `confirm_delivery` | `True` | 新建 channel 时启用 publisher confirm。 |
| 同上 | `host` | `RABBITMQ_HOST` / `"localhost"` | 映射为 AMQPStorm 的 `hostname`。 |
| 同上 | `port` | `RABBITMQ_PORT` / `5672` | env 值用 `int()` 转换。 |
| 同上 | `username` | `RABBITMQ_USERNAME` / `"guest"` | 不要在共享环境依赖 guest。 |
| 同上 | `password` | `RABBITMQ_PASSWORD` / `"guest"` | 生产环境用 secret manager 或明确传入。 |
| 同上 | `client_name` | `use-rabbitmq-client-<5位随机hex>` | 写入 `client_properties.connection_name`。 |
| 同上 | `**kwargs` | 无 | 原样加入 `amqpstorm.Connection(**parameters)`，例如 `virtual_host`。 |
| 类属性 | `MAX_SEND_ATTEMPTS` | `6` | `send()` 最多执行 6 次 publish；失败后关闭连接并 sleep。 |
| 类属性 | `MAX_CONNECTION_ATTEMPTS` | `float("inf")` | 默认无限重试连接。 |
| 类属性 | `RECONNECTION_DELAY` | `1` | 发送重试固定等待 1 秒；连接重试从 1 秒指数增长。 |
| 类属性 | `MAX_CONNECTION_DELAY` | `32` | 连接重试延迟上限，单位秒。 |
| `declare_queue(...)` | `durable` | `True` | 先 passive declare，404 后按同一 durable 值 active declare。 |
| `send(...)` | `message` | 必填 | 只接受 `str` 或 `bytes`，并原样返回。 |
| `send(...)` | `properties` | `None` | 传 AMQPStorm 消息属性；`kwargs` 转发给 `Basic.publish()`。 |
| `start_consuming(...)` | `prefetch` | `1` | 调用 `basic.qos(prefetch_count=prefetch)`。 |
| `start_consuming(...)` | `no_ack` | `False` | 从 `kwargs` 中单独提取；传 `True` 表示 broker 自动 ack。 |
| `listener(...)` | `queue_name` / `no_ack` / `**kwargs` | 同上 | 先声明队列，再启动 daemon thread。 |

| 环境变量 | 默认值 |
| --- | --- |
| `RABBITMQ_HOST` | `localhost` |
| `RABBITMQ_PORT` | `5672` |
| `RABBITMQ_USERNAME` | `guest` |
| `RABBITMQ_PASSWORD` | `guest` |

## Common pitfalls

1. **构造器是 keyword-only**：`RabbitMQStore("localhost")` 会失败，必须写 `host="localhost"`。
2. **`send()` 不创建队列**：先 `declare_queue()`，否则 broker 会拒绝 publish。
3. **队列声明先 passive**：`declare_queue()` 第一次使用 `passive=True`；只有 404 才重新 active declare。与已有队列 durable 设置冲突时仍会抛错。
4. **确认只对新 channel 生效**：`confirm_delivery=True` 在创建默认或额外 channel 时调用 `confirm_deliveries()`；构造器本身不连接 broker。
5. **listener 返回 Thread**：`@store.listener(...)` 和 `@useRabbitListener(...)` 装饰后拿到的都是 daemon `threading.Thread`，不是回调函数。
6. **装饰器立即连接**：listener 创建时先声明队列并建立连接，随后线程进入消费循环；不要在导入阶段写 listener，除非允许导入时依赖 broker。
7. **消费者是同步 daemon 线程**：没有 async API。FastAPI lifespan 可以持有它，但回调不能用 `await`。
8. **listener 固定用默认 channel**：`listener()` 没有 `channel_id` 参数；多 channel 消费需要其他编排方案。
9. **`stop_listener()` 只操作默认 channel**：对默认 channel 的 listener 使用它；要清理全部资源用 `shutdown()`。
10. **发送失败会重建连接**：`send()` 捕获所有 `Exception`，先 `del connection`，最多执行 6 次。没有内置幂等键；broker 或网络异常后要保证业务幂等。
11. **默认连接重试无限**：`MAX_CONNECTION_ATTEMPTS` 是 `float("inf")`；要有限重试可在首次连接前改类属性，例如 `RabbitMQStore.MAX_CONNECTION_ATTEMPTS = 3`。
12. **连接重试有退避**：延迟从 1 秒翻倍到 32 秒；不要把无 broker 的启动过程误认为立即失败。
13. **`properties` 与 publish 参数分开**：`send(..., properties=..., mandatory=True)` 中的 `mandatory` 是 `Basic.publish()` 参数，不是消息属性。
14. **手动管理资源必须 finally**：不用 `with` 时，正常路径和异常路径都要调用 `shutdown()`；仅删除 Python 对象不可靠。
15. **env 只做构造默认值**：包不加载 `.env`；显式参数优先，未传的参数才读 `RABBITMQ_*`。
16. **0 是 falsy 连接参数**：显式传 `port=0` 会回落到 env 或默认 5672；不要依赖 falsy 参数表达“禁用”。
17. **`__version__` 从包元数据读取**：`use_rabbitmq.__version__` 由 `importlib.metadata` 解析，未安装分发时回退 `0.0.0`；它不在 `__all__` 中，需要显式引用或改用 `importlib.metadata.version("use-rabbitmq")`。
18. **消息体类型有限**：`send()` 类型边界是 `str`/`bytes`；对象要先 JSON 或 pickle 编码，并设置合适的 content type。

## Validation

仓库自身基线（无 broker 时只跑单元测试）：

```bash
# shell：在仓库根目录执行
uv venv --clear --python 3.11 .venv
uv pip install --python .venv/bin/python -e . pytest
.venv/bin/pytest -q -m "not integration"
```

预期：`26 passed, 5 deselected`。pytest 会提示 `integration` 是未注册 marker，这是仓库当前的已知 warning。CI 提供 RabbitMQ 服务后执行 `pytest tests/`，覆盖 5 个集成用例。

公开 API 与构造矩阵：

```python
# file: check_public_api.py
import importlib.metadata
import use_rabbitmq

REQUIRED = ["RabbitMQStore", "RabbitListener", "useRabbitMQ", "useRabbitListener"]

missing = [name for name in REQUIRED if not hasattr(use_rabbitmq, name)]
assert not missing, f"missing: {missing}"
assert use_rabbitmq.useRabbitMQ is use_rabbitmq.RabbitMQStore
assert use_rabbitmq.useRabbitListener is use_rabbitmq.RabbitListener
assert importlib.metadata.version("use-rabbitmq") == "0.3.2"
assert importlib.metadata.requires("use-rabbitmq") == ["amqpstorm (>=2.10.8,<3.0.0)"]
print(f"public API OK: {len(REQUIRED)} names")
```

预期输出：`public API OK: 4 names`。

离线行为验收（不依赖 broker）：

```python
# file: check_offline_behavior.py
from unittest.mock import Mock, patch

from amqpstorm.exception import AMQPChannelError
from use_rabbitmq import RabbitMQStore


def main() -> None:
    mq = RabbitMQStore(
        host="rabbit.internal",
        port=5673,
        username="svc-rabbitmq",
        password="replace-me",
        client_name="skill-check",
    )
    assert mq.parameters["hostname"] == "rabbit.internal"
    assert mq.parameters["port"] == 5673
    assert mq.parameters["client_properties"]["connection_name"] == "skill-check"

    with patch("use_rabbitmq.amqpstorm.Connection") as connection_cls:
        connection = Mock()
        connection.is_open = True
        channel = Mock()
        channel.is_open = True
        connection.channel.return_value = channel
        connection_cls.return_value = connection

        mq.declare_queue("orders")
        assert channel.queue.declare.call_args_list[0].args == ("orders",)
        assert channel.queue.declare.call_args_list[0].kwargs == {
            "passive": True,
            "durable": True,
        }
        assert channel.confirm_deliveries.call_count == 1

        channel.queue.declare.side_effect = [
            AMQPChannelError("NOT_FOUND", reply_code=404),
            {"message_count": 0},
        ]
        mq.declare_queue("missing-orders", durable=False)
        assert channel.queue.declare.call_args_list[-2].kwargs == {
            "passive": True,
            "durable": False,
        }
        assert channel.queue.declare.call_args_list[-1].kwargs == {"durable": False}

        sent = mq.send("orders", "hello", properties={"content_type": "text/plain"})
        assert sent == "hello"
        channel.basic.publish.assert_called_once_with(
            "hello",
            "orders",
            properties={"content_type": "text/plain"},
        )

        del mq.connection
        connection.close.assert_called_once()


if __name__ == "__main__":
    main()
```

预期：脚本正常结束且无输出。它固定参数映射、confirm、passive/404 创建路径、publish 参数和关闭行为；不验证真实网络传输。

接入后的 broker 验收边界：

- `get_message_counts()` 在发送后至少返回 1。
- 带真实 broker 执行 CI 中 5 个 integration 用例，覆盖连接、channel、send/receive、purge 和 listener。
- 本文件不依赖本地 RabbitMQ 验证 TLS、virtual host 权限、消费者 qos 的实际生效值或断线时的 broker 侧行为。

## Version & compatibility

- **基准**：`use-rabbitmq 0.3.2`（2026-12-17 main commit `d25ad4b`）；PyPI 元数据 `Requires-Python >=3.11,<4.0`、License MIT。
- **Python 边界**：当前 main 和 CI 只覆盖 Python 3.11；不要按 README 或 PyPI 旧版假设 3.8/3.9 支持。
- **AMQPStorm 边界**：约束为 `>=2.10.8,<3.0.0`；本文件在隔离 venv 中实际安装了 `amqpstorm 2.11.1`。
- **0.x API 稳定性**：项目仍是 0.x，minor/patch 升级可能调整行为；建议约束为 `use-rabbitmq>=0.3.2,<0.4`。
- **打包边界**：wheel 只包含 `use_rabbitmq/` 包；`skills/use-rabbitmq/SKILL.md` 不进入 wheel。
- **异步风险**：包依赖 AMQPStorm 同步客户端；不要在 asyncio 事件循环中阻塞调用 `send()` 或启动消费的线程外逻辑，必要时使用 worker/process/thread 池并显式管理停机。
