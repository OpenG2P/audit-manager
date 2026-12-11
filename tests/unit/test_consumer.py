"""
Unit tests for the Kafka → Postgres consumer: a failed write is read again
(not skipped), and what was read is written and committed before a
rebalance takes the partitions and before the consumer stops.

Fake Kafka consumer and Postgres engine — no infrastructure needed.

    pytest tests/unit/ -v
"""

from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import CommitFailedError
from sqlalchemy.exc import IntegrityError

from audit_manager.config import KafkaConfig
from audit_manager.kafka.consumer import AuditConsumer, _FlushOnRevoke

TOPIC = "openg2p.audit.events"
SAMPLE = json.loads(
    (Path(__file__).parent.parent / "sample-events" / "01-login-success.json").read_text()
)


def _record(partition: int, offset: int) -> SimpleNamespace:
    value = dict(SAMPLE, id=f"p{partition}-o{offset}")
    return SimpleNamespace(topic=TOPIC, partition=partition, offset=offset, value=value)


class FakeEngine:
    def __init__(self) -> None:
        self.fail = 0  # number of next writes that fail (connection error)
        self.refused: set[str] = set()  # ids Postgres refuses (data error)
        self.rows: list[str] = []
        self.log: list[str] = []

    @asynccontextmanager
    async def begin(self):
        if self.fail:
            self.fail -= 1
            raise ConnectionError("postgres down")

        engine = self

        class Conn:
            async def execute(self, _sql, rows):
                if any(r["id"] in engine.refused for r in rows):
                    raise IntegrityError(
                        "INSERT", {}, Exception('no partition of relation "audit_events"')
                    )
                engine.rows.extend(r["id"] for r in rows)
                engine.log.append(f"insert {len(rows)}")

        yield Conn()


class FakeConsumer:
    """Stands in for AIOKafkaConsumer: a log per partition and a position."""

    def __init__(self, log: list[str], partitions=(0, 1)) -> None:
        self.assigned = {TopicPartition(TOPIC, p) for p in partitions}
        self.records: dict[TopicPartition, list[SimpleNamespace]] = {}
        self.position: dict[TopicPartition, int] = {}
        self.commits: list[dict[TopicPartition, int]] = []
        self.seeks: list[tuple[TopicPartition, int]] = []
        self.commit_error: Exception | None = None
        self.log = log
        self.stopped = False

    def add(self, partition: int, count: int) -> None:
        tp = TopicPartition(TOPIC, partition)
        log = self.records.setdefault(tp, [])
        for _ in range(count):
            log.append(_record(partition, len(log)))

    def assignment(self):
        return set(self.assigned)

    def seek(self, tp, offset):
        self.seeks.append((tp, offset))
        self.position[tp] = offset

    async def commit(self, offsets):
        if self.commit_error is not None:
            raise self.commit_error
        self.commits.append(dict(offsets))
        self.log.append("commit")

    async def getmany(self, timeout_ms, max_records):
        out: dict[TopicPartition, list] = {}
        for tp in self.assigned:
            new = self.records.get(tp, [])[self.position.get(tp, 0):]
            if new:
                out[tp] = new
                self.position[tp] = new[-1].offset + 1
        if not out:
            await asyncio.sleep(timeout_ms / 1000)
        return out

    async def stop(self):
        self.stopped = True
        self.log.append("leave group")


def _consumer(engine: FakeEngine, flush_interval_ms: int = 50):
    c = AuditConsumer(
        cfg=KafkaConfig(),
        engine=engine,
        batch_max_records=500,
        flush_interval_ms=flush_interval_ms,
        stop_timeout_s=2,
    )
    fake = FakeConsumer(engine.log)
    c._consumer = fake
    return c, fake


@pytest.mark.asyncio
async def test_failed_write_seeks_back_and_does_not_commit() -> None:
    engine = FakeEngine()
    c, kafka = _consumer(engine)
    engine.fail = 1
    c._batch = [_record(0, 5), _record(0, 6), _record(1, 9)]

    await c._flush_pending(seek_back_on_failure=True)

    assert kafka.commits == []
    assert sorted(kafka.seeks) == [
        (TopicPartition(TOPIC, 0), 5),
        (TopicPartition(TOPIC, 1), 9),
    ]
    assert c._backoff_s > 0


@pytest.mark.asyncio
async def test_failed_write_is_read_again_not_skipped(monkeypatch) -> None:
    import audit_manager.kafka.consumer as consumer_module

    monkeypatch.setattr(consumer_module, "_RETRY_BACKOFF_MIN_S", 0.01)
    engine = FakeEngine()
    c, kafka = _consumer(engine)
    engine.fail = 1
    kafka.add(0, 2)

    c._task = asyncio.create_task(c._run())
    for _ in range(100):
        if kafka.commits:
            break
        await asyncio.sleep(0.02)
    await c.stop()

    assert engine.rows == ["p0-o0", "p0-o1"]
    assert kafka.commits == [{TopicPartition(TOPIC, 0): 2}]


@pytest.mark.asyncio
async def test_row_in_a_month_without_partition_is_written_after_creating_it(
    monkeypatch,
) -> None:
    import audit_manager.kafka.consumer as consumer_module

    engine = FakeEngine()
    c, kafka = _consumer(engine)
    engine.refused = {"p0-o1"}  # dated in a month with no partition yet
    created: list[str] = []

    async def ensure(_engine, instants):
        created.extend(sorted({f"{t:%Y-%m}" for t in instants}))
        engine.refused.clear()

    monkeypatch.setattr(consumer_module, "ensure_month_partitions", ensure)
    c._batch = [_record(0, 0), _record(0, 1), _record(0, 2)]

    await c._flush_pending(seek_back_on_failure=True)

    assert created == ["2026-04"]  # the sample event's month
    assert engine.rows == ["p0-o0", "p0-o1", "p0-o2"]
    assert kafka.commits == [{TopicPartition(TOPIC, 0): 3}]
    assert kafka.seeks == [] and c._backoff_s == 0


@pytest.mark.asyncio
async def test_a_refused_row_does_not_hold_up_the_others(monkeypatch, caplog) -> None:
    import audit_manager.kafka.consumer as consumer_module

    async def ensure(_engine, _instants):
        pass

    monkeypatch.setattr(consumer_module, "ensure_month_partitions", ensure)
    engine = FakeEngine()
    c, kafka = _consumer(engine)
    engine.refused = {"p0-o1"}
    c._batch = [_record(0, 0), _record(0, 1), _record(0, 2)]

    with caplog.at_level(logging.ERROR, logger="audit_manager.kafka.consumer"):
        await c._flush_pending(seek_back_on_failure=True)

    assert engine.rows == ["p0-o0", "p0-o2"]
    assert kafka.commits == [{TopicPartition(TOPIC, 0): 3}]
    assert kafka.seeks == []
    assert any("dropped, Postgres refused it: id=p0-o1" in r.getMessage()
               for r in caplog.records)


@pytest.mark.asyncio
async def test_only_assigned_partitions_are_committed() -> None:
    engine = FakeEngine()
    c, kafka = _consumer(engine)
    kafka.assigned = {TopicPartition(TOPIC, 1)}
    c._batch = [_record(0, 4), _record(1, 7)]

    await c._flush_pending(seek_back_on_failure=True)

    assert engine.rows == ["p0-o4", "p1-o7"]
    assert kafka.commits == [{TopicPartition(TOPIC, 1): 8}]


@pytest.mark.asyncio
async def test_commit_failure_does_not_stop_the_loop() -> None:
    engine = FakeEngine()
    c, kafka = _consumer(engine)
    kafka.commit_error = CommitFailedError("rebalanced")
    kafka.add(0, 1)

    c._task = asyncio.create_task(c._run())
    for _ in range(50):
        if engine.rows:
            break
        await asyncio.sleep(0.02)
    kafka.commit_error = None
    kafka.add(0, 1)
    for _ in range(50):
        if kafka.commits:
            break
        await asyncio.sleep(0.02)

    assert not c._task.done()
    await c.stop()
    assert kafka.commits == [{TopicPartition(TOPIC, 0): 2}]


@pytest.mark.asyncio
async def test_rebalance_writes_and_commits_before_partitions_go() -> None:
    engine = FakeEngine()
    c, kafka = _consumer(engine)
    c._batch = [_record(0, 10), _record(1, 20)]

    await _FlushOnRevoke(c).on_partitions_revoked(kafka.assigned)

    assert engine.rows == ["p0-o10", "p1-o20"]
    assert kafka.commits == [
        {TopicPartition(TOPIC, 0): 11, TopicPartition(TOPIC, 1): 21}
    ]
    assert c._batch == []


@pytest.mark.asyncio
async def test_stop_writes_and_commits_then_leaves_the_group(caplog) -> None:
    engine = FakeEngine()
    # Long flush interval: the records are still in the batch when stop() comes.
    c, kafka = _consumer(engine, flush_interval_ms=60_000)
    kafka.add(0, 2)
    c._task = asyncio.create_task(c._run())
    for _ in range(50):
        if c._batch:
            break
        await asyncio.sleep(0.01)
    assert engine.rows == []

    with caplog.at_level(logging.WARNING, logger="audit_manager.kafka.consumer"):
        await asyncio.wait_for(c.stop(), 1)  # does not wait out the poll
    assert [r.getMessage() for r in caplog.records] == []

    assert engine.rows == ["p0-o0", "p0-o1"]
    assert engine.log == ["insert 2", "commit", "leave group"]
    assert kafka.commits == [{TopicPartition(TOPIC, 0): 2}]


@pytest.mark.asyncio
async def test_subscribes_before_start(monkeypatch) -> None:
    """start() waits for the subscribed topic; subscribing after it would join
    with no partitions until the next metadata refresh (up to 5 minutes)."""
    import audit_manager.kafka.consumer as consumer_module

    calls: list[str] = []

    class Recorder:
        def __init__(self, *topics, **kwargs):
            calls.append(f"init topics={list(topics)}")

        def subscribe(self, topics, listener=None):
            calls.append(f"subscribe {topics} listener={type(listener).__name__}")

        async def start(self):
            calls.append("start")

        async def getmany(self, timeout_ms, max_records):
            await asyncio.sleep(timeout_ms / 1000)
            return {}

        async def stop(self):
            pass

    monkeypatch.setattr(consumer_module, "AIOKafkaConsumer", Recorder)
    c = AuditConsumer(cfg=KafkaConfig(), engine=FakeEngine(),
                      batch_max_records=500, flush_interval_ms=50)
    await c.start()
    await c.stop()

    assert calls == [
        "init topics=[]",
        f"subscribe ['{TOPIC}'] listener=_FlushOnRevoke",
        "start",
    ]
