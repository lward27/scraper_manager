import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import aio_pika
import pytest

from scraper_manager.rabbitmq_client import RabbitMQClient


def make_config():
    return SimpleNamespace(
        services=SimpleNamespace(rabbitmq_url="amqp://test"),
        queue=SimpleNamespace(
            prefetch_count=8,
            work_queue="work.test",
            retry_queue="retry.test",
            dlq_queue="dlq.test",
        ),
    )


@pytest.mark.asyncio
async def test_connect_declares_durable_work_retry_and_dlq_queues(monkeypatch):
    work_queue = SimpleNamespace(consume=AsyncMock(), cancel=AsyncMock())
    channel = SimpleNamespace(
        set_qos=AsyncMock(),
        declare_queue=AsyncMock(side_effect=[work_queue, object(), object()]),
        default_exchange=SimpleNamespace(publish=AsyncMock()),
    )
    connection = SimpleNamespace(channel=AsyncMock(return_value=channel), close=AsyncMock())
    connect_robust = AsyncMock(return_value=connection)
    monkeypatch.setattr(aio_pika, "connect_robust", connect_robust)

    client = RabbitMQClient(make_config())
    await client.connect()

    connect_robust.assert_awaited_once_with("amqp://test")
    channel.set_qos.assert_awaited_once_with(prefetch_count=8)
    assert channel.declare_queue.await_args_list[0].args == ("work.test",)
    assert channel.declare_queue.await_args_list[0].kwargs == {"durable": True}
    assert channel.declare_queue.await_args_list[1].args == ("retry.test",)
    assert channel.declare_queue.await_args_list[1].kwargs == {
        "durable": True,
        "arguments": {
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": "work.test",
        },
    }
    assert channel.declare_queue.await_args_list[2].args == ("dlq.test",)
    assert channel.declare_queue.await_args_list[2].kwargs == {"durable": True}

    handler = object()
    await client.consume(handler)
    work_queue.consume.assert_awaited_once_with(handler, no_ack=False)


@pytest.mark.asyncio
async def test_publish_task_retry_and_dlq_preserve_routing_contract():
    publish = AsyncMock()
    client = RabbitMQClient(make_config())
    client.channel = SimpleNamespace(default_exchange=SimpleNamespace(publish=publish))
    task = {"run_id": "test-run", "ticker": "TEST"}

    await client.publish_task(task)
    work_message = publish.await_args_list[0].args[0]
    assert publish.await_args_list[0].kwargs == {"routing_key": "work.test"}
    assert json.loads(work_message.body) == task
    assert work_message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
    assert work_message.content_type == "application/json"

    await client.publish_retry(task, delay_seconds=1.25, error="temporary")
    retry_message = publish.await_args_list[1].args[0]
    assert publish.await_args_list[1].kwargs == {"routing_key": "retry.test"}
    assert retry_message.expiration == 1.25
    assert retry_message.properties.expiration == "1250"
    assert retry_message.headers == {"retry_error": "temporary"}
    assert json.loads(retry_message.body) == task

    await client.publish_retry(task, delay_seconds=0, error="immediate")
    minimum_delay_message = publish.await_args_list[2].args[0]
    assert minimum_delay_message.expiration == 0.001
    assert minimum_delay_message.properties.expiration == "1"

    await client.publish_dlq(task, error="exhausted")
    dlq_message = publish.await_args_list[3].args[0]
    assert publish.await_args_list[3].kwargs == {"routing_key": "dlq.test"}
    assert json.loads(dlq_message.body) == {"error": "exhausted", "payload": task}
