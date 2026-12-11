"""
Unit tests for the ingest queue → Kafka producer: batching, backpressure,
retries and sending what is queued on stop.

A fake Kafka client stands in for aiokafka — no Kafka needed.

    pytest tests/unit/ -v
"""

from __future__ import annotations

import asyncio
import logging

import httpx
import pytest
from aiokafka.errors import KafkaConnectionError, MessageSizeTooLargeError

import audit_manager.kafka.producer as producer_module
from audit_manager.config import KafkaConfig, KafkaProducerConfig
from audit_manager.kafka.producer import AuditProducer, IngestStopped
from audit_manager.schema.cloud_event import CloudEvent


class FakeKafkaProducer:
    """Stands in for AIOKafkaProducer.

    `send()` returns a future that is acknowledged after `ack_delay` seconds,
    or never if `hold` is set (until `stop()` flushes). `failures` maps an
    event id to the errors its successive sends fail with.
    """

    def __init__(self, **kwargs) -> None:
        self.kwargs = kwargs
        self.ack_delay = 0.001
        self.hold = False
        self.failures: dict[str, list[Exception]] = {}
        self.send_raises: dict[str, Exception] = {}
        self.delivered: list[tuple[str | None, str]] = []  # (key, id) in order
        self.pending: list[tuple[asyncio.Future, str | None, str]] = []
        self.max_pending = 0
        self.attempts: dict[str, int] = {}
        self.stopped = False

    async def start(self) -> None:
        pass

    async def send(self, topic, value=None, key=None):
        event_id = value["id"]
        self.attempts[event_id] = self.attempts.get(event_id, 0) + 1
        if event_id in self.send_raises:
            raise self.send_raises[event_id]
        fut = asyncio.get_running_loop().create_future()
        errors = self.failures.get(event_id)
        if errors:
            fut.set_exception(errors.pop(0))
            return fut
        self.pending.append((fut, key, event_id))
        self.max_pending = max(self.max_pending, len(self.pending))
        if not self.hold:
            asyncio.get_running_loop().call_later(self.ack_delay, self._ack, fut)
        return fut

    def _ack(self, fut: asyncio.Future) -> None:
        for i, (f, key, event_id) in enumerate(self.pending):
            if f is fut:
                del self.pending[i]
                self.delivered.append((key, event_id))
                f.set_result(None)
                return

    async def stop(self) -> None:
        # Like aiokafka: flush what the client holds before closing.
        for fut, _, _ in list(self.pending):
            self._ack(fut)
        self.stopped = True


def _event(i: int, subject: str | None = None) -> CloudEvent:
    return CloudEvent.model_validate(
        {
            "specversion": "1.0",
            "id": f"ev-{i}",
            "source": "/openg2p/test",
            "type": "org.openg2p.test.done",
            "time": "2026-12-11T10:00:00Z",
            "subject": subject,
            "data": {
                "actor": {"type": "user", "id": f"u_{i % 7}"},
                "action": "done",
                "outcome": "success",
            },
        }
    )


def _cfg(send_batch_size: int = 500, send_retries: int = 5) -> KafkaConfig:
    return KafkaConfig(
        producer=KafkaProducerConfig(
            send_batch_size=send_batch_size,
            send_retries=send_retries,
            retry_backoff_ms=0,
        )
    )


@pytest.fixture
def fake_kafka(monkeypatch):
    created: list[FakeKafkaProducer] = []

    def factory(**kwargs):
        fake = FakeKafkaProducer(**kwargs)
        created.append(fake)
        return fake

    monkeypatch.setattr(producer_module, "AIOKafkaProducer", factory)
    return created


async def _started(fake_kafka, **kwargs) -> tuple[AuditProducer, FakeKafkaProducer]:
    p = AuditProducer(
        cfg=_cfg(**{k: kwargs.pop(k) for k in list(kwargs) if k.startswith("send_")}),
        **kwargs,
    )
    await p.start()
    return p, fake_kafka[-1]


# -----------------------------------------------------------------------------
# Batching
# -----------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sends_in_batches_not_one_at_a_time(fake_kafka) -> None:
    p, kafka = await _started(fake_kafka, queue_max_size=10_000, send_batch_size=500)
    events = [_event(i) for i in range(1200)]
    for ev in events:
        p.enqueue(ev)

    await asyncio.wait_for(p._queue.join(), 5)

    # A whole batch is handed to the client before any acknowledgement is
    # awaited (one at a time would keep this at 1).
    assert kafka.max_pending == 500
    assert [event_id for _, event_id in kafka.delivered] == [e.id for e in events]
    await p.stop()


@pytest.mark.asyncio
async def test_key_is_subject_else_actor_id(fake_kafka) -> None:
    p, kafka = await _started(fake_kafka, queue_max_size=10)
    p.enqueue(_event(1, subject="farmer/F1"))
    p.enqueue(_event(2))
    await asyncio.wait_for(p._queue.join(), 5)
    assert kafka.delivered == [("farmer/F1", "ev-1"), ("u_2", "ev-2")]
    await p.stop()


# -----------------------------------------------------------------------------
# Backpressure
# -----------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_full_queue_refuses_events(fake_kafka) -> None:
    p, kafka = await _started(fake_kafka, queue_max_size=5, send_batch_size=3)
    kafka.hold = True  # broker never acknowledges

    p.enqueue(_event(0))
    await asyncio.sleep(0.01)  # the worker takes it and waits for the ack
    for i in range(1, 6):
        p.enqueue(_event(i))
    with pytest.raises(asyncio.QueueFull):
        p.enqueue(_event(99))
    assert p.queue_depth() == 5

    kafka.hold = False
    for fut, _, _ in list(kafka.pending):
        kafka._ack(fut)
    await asyncio.wait_for(p._queue.join(), 5)
    assert len(kafka.delivered) == 6
    await p.stop()


@pytest.mark.asyncio
async def test_api_answers_503_when_queue_full_and_when_stopping(
    fake_kafka, monkeypatch
) -> None:
    import audit_manager.main as main_module
    from audit_manager.main import app

    p, kafka = await _started(fake_kafka, queue_max_size=1, send_batch_size=1)
    kafka.hold = True
    monkeypatch.setattr(main_module, "_producer", p)
    monkeypatch.setattr(main_module, "_startup_complete", True)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
        url = "/v1/auditmanager/events"
        body = lambda i: _event(i).model_dump(mode="json")  # noqa: E731

        assert (await client.post(url, json=body(1))).status_code == 202
        await asyncio.sleep(0.01)  # taken by the worker, waiting for the ack
        assert (await client.post(url, json=body(2))).status_code == 202  # queued
        full = await client.post(url, json=body(3))
        assert full.status_code == 503
        assert full.json()["errors"][0]["errorCode"] == "AUD-004"

        stopping = asyncio.create_task(p.stop())
        await asyncio.sleep(0.01)
        refused = await client.post(url, json=body(4))
        assert refused.status_code == 503
        assert refused.json()["errors"][0]["errorCode"] == "AUD-005"

        kafka.hold = False
        for fut, _, _ in list(kafka.pending):
            kafka._ack(fut)
        await asyncio.wait_for(stopping, 5)
    assert [event_id for _, event_id in kafka.delivered] == ["ev-1", "ev-2"]


# -----------------------------------------------------------------------------
# Failed sends
# -----------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_failed_sends_are_retried_without_losing_the_batch(fake_kafka) -> None:
    p, kafka = await _started(fake_kafka, queue_max_size=100, send_retries=3)
    kafka.failures = {
        "ev-3": [KafkaConnectionError(), KafkaConnectionError()],
        "ev-7": [KafkaConnectionError()],
    }
    for i in range(10):
        p.enqueue(_event(i))
    await asyncio.wait_for(p._queue.join(), 5)

    assert sorted(event_id for _, event_id in kafka.delivered) == sorted(
        f"ev-{i}" for i in range(10)
    )
    assert kafka.attempts["ev-3"] == 3
    assert kafka.attempts["ev-7"] == 2
    assert kafka.attempts["ev-0"] == 1  # the rest of the batch is not resent
    await p.stop()


@pytest.mark.asyncio
async def test_unsendable_event_is_dropped_and_logged(fake_kafka, caplog) -> None:
    p, kafka = await _started(fake_kafka, queue_max_size=100, send_retries=3)
    kafka.send_raises = {"ev-1": MessageSizeTooLargeError()}
    kafka.failures = {"ev-2": [KafkaConnectionError()] * 4}  # more than retries

    with caplog.at_level(logging.ERROR, logger=producer_module.__name__):
        for i in range(4):
            p.enqueue(_event(i))
        await asyncio.wait_for(p._queue.join(), 5)

    assert sorted(event_id for _, event_id in kafka.delivered) == ["ev-0", "ev-3"]
    assert kafka.attempts["ev-1"] == 1  # not retriable: not sent again
    assert kafka.attempts["ev-2"] == 4  # first send + 3 retries
    dropped = [r.getMessage() for r in caplog.records if "dropped" in r.getMessage()]
    assert any("id=ev-1" in m for m in dropped)
    assert any("id=ev-2" in m for m in dropped)
    await p.stop()


# -----------------------------------------------------------------------------
# Stopping
# -----------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_stop_sends_what_is_queued(fake_kafka) -> None:
    p, kafka = await _started(fake_kafka, queue_max_size=10_000, send_batch_size=100)
    kafka.ack_delay = 0.005
    for i in range(1000):
        p.enqueue(_event(i))

    await p.stop()

    assert len(kafka.delivered) == 1000
    assert p.queue_depth() == 0
    assert kafka.stopped
    with pytest.raises(IngestStopped):
        p.enqueue(_event(1001))


@pytest.mark.asyncio
async def test_stop_is_bounded_and_logs_what_is_dropped(fake_kafka, caplog) -> None:
    p, kafka = await _started(
        fake_kafka, queue_max_size=100, send_batch_size=2, drain_timeout_s=0.2
    )
    kafka.failures = {f"ev-{i}": [KafkaConnectionError()] * 100 for i in range(5)}
    p._retry_backoff_s = 0.05  # keeps retrying the first batch past the timeout
    for i in range(5):
        p.enqueue(_event(i))

    with caplog.at_level(logging.ERROR, logger=producer_module.__name__):
        await asyncio.wait_for(p.stop(), 2)

    assert kafka.stopped
    dropped = {
        r.getMessage().split("id=")[1].split()[0]
        for r in caplog.records
        if "dropped, not sent" in r.getMessage()
    }
    assert dropped == {f"ev-{i}" for i in range(5)}
    assert any("5 audit events dropped" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_events_flushed_by_the_client_on_close_are_not_reported_lost(
    fake_kafka, caplog
) -> None:
    p, kafka = await _started(fake_kafka, queue_max_size=100, drain_timeout_s=0.05)
    kafka.hold = True  # acknowledged only by the client's flush on stop()
    for i in range(3):
        p.enqueue(_event(i))
    await asyncio.sleep(0.01)

    with caplog.at_level(logging.ERROR, logger=producer_module.__name__):
        await p.stop()

    assert len(kafka.delivered) == 3
    assert not [r for r in caplog.records if "dropped, not sent" in r.getMessage()]
