"""
Kafka producer and the in-process drain worker.

Flow:
  HTTP handler  --put_nowait-->  asyncio.Queue  --drain_worker-->  Kafka
The HTTP handler never awaits Kafka; it only blocks on an O(1) queue put. The
drain worker takes up to `send_batch_size` events from the queue, hands them
all to the Kafka client at once and waits for the broker's acknowledgements
together. A bounded queue means overload surfaces as 503 rather than silent
loss.

Stopping (`stop()`): new events are refused (the API answers 503), what is
queued is sent within `drain_timeout_seconds`, then the Kafka client is closed.
Any event that still could not be sent is logged by id as dropped.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Optional

from aiokafka import AIOKafkaProducer
from aiokafka.errors import MessageSizeTooLargeError

from ..config import KafkaConfig
from ..schema.cloud_event import CloudEvent

logger = logging.getLogger(__name__)

# Upper bound for the wait between two attempts to send the same events.
_MAX_RETRY_BACKOFF_S = 10.0
# How long `stop()` gives the Kafka client to flush and close, after the drain.
_CLOSE_TIMEOUT_S = 5.0


class IngestStopped(Exception):
    """The producer is not accepting events: it is stopping or not started."""


def _normalize_acks(acks: str | int) -> int | str:
    """aiokafka accepts 0 | 1 | -1 | "all" (ints must be real ints, not strings)."""
    if isinstance(acks, int):
        return acks
    s = str(acks).strip().lower()
    if s == "all":
        return "all"
    return int(s)   # "0" | "1" | "-1"


def _is_retriable(exc: BaseException) -> bool:
    """Sending again cannot fix an event that is too large or not serializable."""
    return not isinstance(exc, (MessageSizeTooLargeError, TypeError, ValueError))


def _delivered(fut: Optional[asyncio.Future]) -> bool:
    return (
        fut is not None
        and fut.done()
        and not fut.cancelled()
        and fut.exception() is None
    )


def _log_dropped(event: CloudEvent, reason: object) -> None:
    # Ids and types only: audit payloads are never written to the logs.
    logger.error(
        "Audit event dropped, not sent to Kafka: id=%s source=%s type=%s (%s)",
        event.id,
        event.source,
        event.type,
        reason,
    )


class AuditProducer:
    """Wraps an AIOKafkaProducer plus the in-process ingest queue."""

    def __init__(
        self,
        cfg: KafkaConfig,
        queue_max_size: int,
        drain_timeout_s: float = 30.0,
    ) -> None:
        self._cfg = cfg
        self._batch_size = cfg.producer.send_batch_size
        self._retries = cfg.producer.send_retries
        self._retry_backoff_s = cfg.producer.retry_backoff_ms / 1000.0
        self._drain_timeout_s = drain_timeout_s
        self._queue: asyncio.Queue[CloudEvent] = asyncio.Queue(maxsize=queue_max_size)
        self._producer: Optional[AIOKafkaProducer] = None
        self._drain_task: Optional[asyncio.Task] = None
        self._accepting = False
        # Events taken from the queue whose delivery is not yet confirmed, with
        # the Kafka client's future once handed over (None until then).
        self._unconfirmed: list[tuple[CloudEvent, Optional[asyncio.Future]]] = []

    # ---- lifecycle ----------------------------------------------------------
    async def start(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._cfg.bootstrap_servers,
            client_id=self._cfg.client_id,
            acks=_normalize_acks(self._cfg.producer.acks),
            linger_ms=self._cfg.producer.linger_ms,
            compression_type=self._cfg.producer.compression_type,
            max_batch_size=self._cfg.producer.max_batch_size,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda v: v.encode("utf-8") if v else None,
        )
        await self._producer.start()
        self._drain_task = asyncio.create_task(
            self._drain_worker(), name="audit-producer-drain"
        )
        self._accepting = True
        logger.info(
            "Kafka producer started (bootstrap=%s, topic=%s)",
            self._cfg.bootstrap_servers,
            self._cfg.topic,
        )

    async def stop(self) -> None:
        """Refuse new events, send what is queued (bounded), then close.

        Kubernetes gives the pod `terminationGracePeriodSeconds` from the
        preStop hook to SIGKILL; `drain_timeout_seconds` plus the close and the
        consumer's stop must fit in it.
        """
        self._accepting = False

        if self._drain_task is not None:
            queued = self._queue.qsize() + len(self._unconfirmed)
            if queued:
                logger.info(
                    "Stopping: sending %d queued audit events to Kafka "
                    "(up to %.0f s)",
                    queued,
                    self._drain_timeout_s,
                )
            joined = asyncio.ensure_future(self._queue.join())
            done, _ = await asyncio.wait(
                {joined, self._drain_task},
                timeout=self._drain_timeout_s,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if joined not in done:
                joined.cancel()
                logger.error(
                    "Stopping: %d audit events still unsent after %.0f s",
                    self._queue.qsize() + len(self._unconfirmed),
                    self._drain_timeout_s,
                )
            self._drain_task.cancel()
            try:
                await self._drain_task
            except asyncio.CancelledError:
                pass
            except Exception:  # noqa: BLE001
                logger.exception("Audit drain worker failed")

        if self._producer is not None:
            # Flushes what the client still holds; its futures then resolve.
            try:
                await asyncio.wait_for(self._producer.stop(), _CLOSE_TIMEOUT_S)
            except asyncio.TimeoutError:
                logger.error("Kafka producer did not close within %.0f s",
                             _CLOSE_TIMEOUT_S)
            except Exception:  # noqa: BLE001
                logger.exception("Kafka producer failed to close")

        dropped = [ev for ev, fut in self._unconfirmed if not _delivered(fut)]
        self._unconfirmed = []
        while not self._queue.empty():
            dropped.append(self._queue.get_nowait())
            self._queue.task_done()
        for ev in dropped:
            _log_dropped(ev, "service stopped before it could be sent")
        if dropped:
            logger.error("Kafka producer stopped; %d audit events dropped",
                         len(dropped))
        else:
            logger.info("Kafka producer stopped; no audit events left unsent")

    # ---- public API ---------------------------------------------------------
    def enqueue(self, event: CloudEvent) -> None:
        """Non-blocking enqueue.

        Raises `asyncio.QueueFull` if overloaded, `IngestStopped` if stopping.
        """
        if not self._accepting:
            raise IngestStopped()
        self._queue.put_nowait(event)

    def queue_depth(self) -> int:
        return self._queue.qsize()

    # ---- internal -----------------------------------------------------------
    async def _drain_worker(self) -> None:
        """Take up to `send_batch_size` queued events and send them together.

        Sending one event and waiting for its acknowledgement before the next
        caps a pod at about 1000 / linger_ms events a second. Here all events
        of a batch are handed to the Kafka client first, which packs them into
        one request per broker, and the acknowledgements are awaited together.

        Order per key is kept: events are handed over in queue order, keyed by
        subject (or actor id) so an entity's events share a partition, and the
        Kafka client sends one request per broker at a time. Only an event
        that has to be sent again after a Kafka error can land after a later
        event of the same key from the same batch; the store orders by
        `occurred_at`, so this changes nothing there.

        The next batch is taken only when this one is acknowledged (or
        dropped), so a slow broker fills the queue and callers get 503.
        """
        while True:
            batch = [await self._queue.get()]
            while len(batch) < self._batch_size:
                try:
                    batch.append(self._queue.get_nowait())
                except asyncio.QueueEmpty:
                    break
            try:
                await self._send_with_retries(batch)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                # A bug, not a Kafka error: never let the worker die.
                logger.exception("Audit drain worker error")
                for ev, fut in self._unconfirmed:
                    if not _delivered(fut):
                        _log_dropped(ev, e)
                self._unconfirmed = []
            finally:
                for _ in batch:
                    self._queue.task_done()

    async def _send_with_retries(self, events: list[CloudEvent]) -> None:
        """Send `events`; resend the ones that failed; log the ones dropped."""
        assert self._producer is not None
        topic = self._cfg.topic
        pending = events
        backoff = self._retry_backoff_s
        attempt = 0
        while True:
            self._unconfirmed = [(ev, None) for ev in pending]
            for i, ev in enumerate(pending):
                try:
                    # Key by subject (or actor_id) so all events for a given
                    # entity land on the same partition in order.
                    fut = await self._producer.send(
                        topic,
                        value=ev.model_dump(mode="json"),
                        key=ev.subject or ev.data.actor.id,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as e:  # noqa: BLE001
                    fut = asyncio.get_running_loop().create_future()
                    fut.set_exception(e)
                self._unconfirmed[i] = (ev, fut)

            # asyncio.wait (not gather): if the worker is cancelled at stop,
            # the client's futures stay alive and resolve on its final flush.
            await asyncio.wait([fut for _, fut in self._unconfirmed])

            failed: list[CloudEvent] = []
            last_error: Optional[BaseException] = None
            for ev, fut in self._unconfirmed:
                exc = fut.exception()
                if exc is None:
                    continue
                if _is_retriable(exc) and attempt < self._retries:
                    failed.append(ev)
                    last_error = exc
                else:
                    _log_dropped(ev, exc)
            if not failed:
                self._unconfirmed = []
                return

            attempt += 1
            logger.warning(
                "%d of %d audit events not sent to Kafka (%s); "
                "sending again in %.1f s (retry %d of %d)",
                len(failed),
                len(pending),
                last_error,
                backoff,
                attempt,
                self._retries,
            )
            self._unconfirmed = [(ev, None) for ev in failed]
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, _MAX_RETRY_BACKOFF_S)
            pending = failed
