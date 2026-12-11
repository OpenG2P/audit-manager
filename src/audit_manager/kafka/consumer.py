"""
Kafka consumer — drains the audit topic and batch-inserts into Postgres.

Delivery model: at-least-once with idempotent writes.
  * We commit offsets only after a successful Postgres COMMIT.
  * Inserts use ON CONFLICT (id, occurred_at) DO NOTHING, so replays of the
    same offset (after a crash) are safe.
  * If the insert fails, the consumer seeks back and reads the same records
    again (with backoff), so a Postgres error never skips records.
  * Before giving up partitions (rebalance) and before stopping, what was read
    is written and committed, so the next owner starts where this one ended.

Horizontal scaling: every replica of the service joins the same consumer group
(`openg2p-audit-consumer`). Kafka assigns partitions; adding pods auto-rebalances.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from aiokafka.structs import ConsumerRecord
from sqlalchemy import text
from sqlalchemy.exc import DataError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine

from ..config import KafkaConfig
from ..models import ensure_month_partitions
from ..schema.cloud_event import CloudEvent

logger = logging.getLogger(__name__)


_INSERT_SQL = text(
    """
    INSERT INTO audit_events (
        id, occurred_at, source, type, subject,
        actor_type, actor_id, resource_type, resource_id,
        action, outcome, reason, trace_id, details
    ) VALUES (
        :id, :occurred_at, :source, :type, :subject,
        :actor_type, :actor_id, :resource_type, :resource_id,
        :action, :outcome, :reason, :trace_id, CAST(:details AS JSONB)
    )
    ON CONFLICT (id, occurred_at) DO NOTHING
    """
)


def _is_refused_row(exc: BaseException) -> bool:
    """Postgres refused the data (e.g. no partition for its month), as opposed
    to a connection or server failure, which is worth retrying as is."""
    return isinstance(exc, (IntegrityError, DataError)) and not getattr(
        exc, "connection_invalidated", False
    )


# Bounds of the wait before reading again after a failed Postgres write.
_RETRY_BACKOFF_MIN_S = 1.0
_RETRY_BACKOFF_MAX_S = 30.0


class _FlushOnRevoke(ConsumerRebalanceListener):
    """Write and commit what was read before the partitions go to another pod."""

    def __init__(self, owner: "AuditConsumer") -> None:
        self._owner = owner

    async def on_partitions_revoked(self, revoked) -> None:
        await self._owner._flush_pending(seek_back_on_failure=False)

    async def on_partitions_assigned(self, assigned) -> None:
        pass


class AuditConsumer:
    """Single-task Kafka consumer that flushes batches to Postgres."""

    def __init__(self, cfg: KafkaConfig, engine: AsyncEngine,
                 batch_max_records: int, flush_interval_ms: int,
                 stop_timeout_s: float = 10.0) -> None:
        self._cfg = cfg
        self._engine = engine
        self._batch_max = batch_max_records
        self._flush_interval_s = flush_interval_ms / 1000.0
        self._stop_timeout_s = stop_timeout_s
        self._consumer: AIOKafkaConsumer | None = None
        self._task: asyncio.Task | None = None
        # Records read but not yet written; shared with the rebalance listener.
        self._batch: list[ConsumerRecord] = []
        self._lock = asyncio.Lock()
        self._stopping = asyncio.Event()
        self._backoff_s = 0.0

    # ---- lifecycle ----------------------------------------------------------
    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            bootstrap_servers=self._cfg.bootstrap_servers,
            group_id=self._cfg.consumer_group,
            client_id=self._cfg.client_id,
            enable_auto_commit=self._cfg.consumer.enable_auto_commit,
            auto_offset_reset=self._cfg.consumer.auto_offset_reset,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )
        # Subscribe before start(): start() then waits for the topic's metadata
        # (creating the topic where the broker auto-creates them), so the first
        # join gets its partitions instead of waiting for a metadata refresh.
        self._consumer.subscribe([self._cfg.topic], listener=_FlushOnRevoke(self))
        await self._consumer.start()
        self._task = asyncio.create_task(self._run(), name="audit-consumer")
        logger.info(
            "Kafka consumer started (group=%s, topic=%s)",
            self._cfg.consumer_group,
            self._cfg.topic,
        )

    async def stop(self) -> None:
        """Stop reading, write and commit what was read, then leave the group.

        Leaving the group (in `AIOKafkaConsumer.stop`) makes Kafka hand this
        pod's partitions to the other pods at once, from the committed offsets.
        """
        self._stopping.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, self._stop_timeout_s)
            except asyncio.TimeoutError:
                logger.error(
                    "Kafka consumer did not finish within %.0f s; records "
                    "not committed will be read again by another pod",
                    self._stop_timeout_s,
                )
            except Exception:  # noqa: BLE001
                logger.exception("Kafka consumer task failed")
        if self._consumer is not None:
            try:
                await asyncio.wait_for(self._consumer.stop(), self._stop_timeout_s)
            except Exception:  # noqa: BLE001
                logger.exception("Kafka consumer failed to close")
        logger.info("Kafka consumer stopped")

    # ---- main loop ----------------------------------------------------------
    async def _run(self) -> None:
        assert self._consumer is not None

        deadline = time.monotonic() + self._flush_interval_s

        while not self._stopping.is_set():
            try:
                if self._backoff_s:
                    # Postgres failed: wait before reading the records again.
                    await self._wait_stopping(self._backoff_s)
                    if self._stopping.is_set():
                        break

                timeout_s = max(deadline - time.monotonic(), 0.0)
                timeout_ms = max(int(timeout_s * 1000), 1)

                result = await self._getmany_or_stop(timeout_ms)
                for records in result.values():
                    self._batch.extend(records)

                now = time.monotonic()
                full = len(self._batch) >= self._batch_max
                timed_out = now >= deadline and self._batch

                if full or timed_out:
                    await self._flush_pending(seek_back_on_failure=True)
                    deadline = time.monotonic() + self._flush_interval_s
                elif not self._batch:
                    # Nothing accumulating — reset deadline so we don't spin.
                    deadline = time.monotonic() + self._flush_interval_s
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                # Never let the loop die: a dead loop keeps its partitions
                # (heartbeats go on) and leaves their records unread.
                logger.exception("Kafka consumer loop error; continuing")
                await self._wait_stopping(_RETRY_BACKOFF_MIN_S)

        # Stopping: write and commit what was read, while still the owner.
        await self._flush_pending(seek_back_on_failure=False)

    async def _getmany_or_stop(self, timeout_ms: int) -> dict:
        """getmany ({TopicPartition: [records...]}), cut short by stop()."""
        assert self._consumer is not None
        fetch = asyncio.ensure_future(
            self._consumer.getmany(timeout_ms=timeout_ms, max_records=self._batch_max)
        )
        stop = asyncio.ensure_future(self._stopping.wait())
        try:
            await asyncio.wait({fetch, stop}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stop.cancel()
            if not fetch.done():
                fetch.cancel()
        if not fetch.done():
            await asyncio.wait([fetch])  # let the cancellation complete
        return {} if fetch.cancelled() else fetch.result()

    async def _wait_stopping(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stopping.wait(), seconds)
        except asyncio.TimeoutError:
            pass

    async def _flush_pending(self, seek_back_on_failure: bool) -> None:
        """Write the records read so far; called by the loop, the rebalance
        listener and on stop (the lock keeps them from overlapping)."""
        async with self._lock:
            if not self._batch:
                return
            records, self._batch = self._batch, []
            ok = await self._flush(records)
            if ok:
                self._backoff_s = 0.0
                return
            self._backoff_s = min(
                max(self._backoff_s * 2, _RETRY_BACKOFF_MIN_S), _RETRY_BACKOFF_MAX_S
            )
            if seek_back_on_failure:
                self._seek_back(records)
            # Otherwise (rebalance, stop) the offsets stay uncommitted and the
            # partitions' next owner reads these records again.

    def _seek_back(self, records: list[ConsumerRecord]) -> None:
        """Read `records` again: without this, the consumer's position has
        moved past them and they would wait for the next rebalance."""
        assert self._consumer is not None
        first: dict[TopicPartition, int] = {}
        for rec in records:
            tp = TopicPartition(rec.topic, rec.partition)
            first[tp] = min(first.get(tp, rec.offset), rec.offset)
        assigned = self._consumer.assignment()
        for tp, offset in first.items():
            if tp in assigned:
                self._consumer.seek(tp, offset)

    async def _flush(self, records: list[ConsumerRecord]) -> bool:
        """Persist `records` to Postgres, then commit Kafka offsets.

        Returns False if Postgres failed (nothing committed).
        """
        assert self._consumer is not None

        rows: list[dict[str, Any]] = []
        bad: list[ConsumerRecord] = []
        for rec in records:
            try:
                ev = CloudEvent.model_validate(rec.value)
                rows.append(ev.to_record())
            except Exception as e:  # noqa: BLE001
                logger.warning("Dropping malformed event at %s:%d: %s",
                               rec.topic, rec.offset, e)
                bad.append(rec)

        if rows and not await self._write(rows):
            return False

        # Compute max offset per partition across the whole batch (including bad
        # messages — we want to advance past them, not re-consume).
        offsets: dict[TopicPartition, int] = {}
        for rec in records:
            tp = TopicPartition(rec.topic, rec.partition)
            offsets[tp] = max(offsets.get(tp, -1), rec.offset)

        # aiokafka commit takes {tp: offset_to_commit}, which is next-to-read
        # (i.e. last_offset + 1). Only partitions still assigned can be
        # committed; the rows are written, and the partitions' new owner reads
        # the rest again (inserts are idempotent).
        assigned = self._consumer.assignment()
        commit_map = {tp: off + 1 for tp, off in offsets.items() if tp in assigned}
        try:
            if commit_map:
                await self._consumer.commit(commit_map)
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "Offset commit failed (%s); %d rows written, another pod may "
                "write them again", e, len(rows),
            )

        logger.info(
            "Persisted %d events (bad=%d) across %d partitions",
            len(rows),
            len(bad),
            len(offsets),
        )
        return True

    async def _insert(self, rows: list[dict[str, Any]]) -> None:
        async with self._engine.begin() as conn:
            await conn.execute(_INSERT_SQL, rows)

    async def _write(self, rows: list[dict[str, Any]]) -> bool:
        """Insert `rows`. Returns False (nothing committed; the caller reads
        them again) if Postgres or the connection failed.

        A row Postgres refuses must not hold up the rows behind it forever:
        create the monthly partitions the rows need and try again; if Postgres
        still refuses some rows, write row by row and drop (and log) only those.
        """
        try:
            await self._insert(rows)
            return True
        except Exception as e:  # noqa: BLE001
            if not _is_refused_row(e):
                # Do NOT commit offsets on failure; the caller seeks back (or
                # the next owner reads them again). Idempotent inserts make
                # this safe.
                logger.exception(
                    "Postgres insert failed for %d rows — offsets not committed",
                    len(rows),
                )
                return False
            logger.warning(
                "Postgres refused a batch of %d rows (%s); ensuring their "
                "monthly partitions", len(rows), str(e).splitlines()[0],
            )

        await ensure_month_partitions(self._engine, [r["occurred_at"] for r in rows])
        try:
            await self._insert(rows)
            return True
        except Exception as e:  # noqa: BLE001
            if not _is_refused_row(e):
                logger.exception("Postgres insert failed for %d rows", len(rows))
                return False

        for row in rows:
            try:
                await self._insert([row])
            except Exception as e:  # noqa: BLE001
                if not _is_refused_row(e):
                    logger.exception("Postgres insert failed for %d rows", len(rows))
                    return False
                # Ids only: audit payloads are never written to the logs.
                logger.error(
                    "Audit event dropped, Postgres refused it: id=%s "
                    "occurred_at=%s (%s)",
                    row["id"], row["occurred_at"], str(e).splitlines()[0],
                )
        return True
