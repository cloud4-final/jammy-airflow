"""Pull B1 control events and confirm delivery only after PostgreSQL commits."""

import asyncio
from contextlib import suppress
import logging
import os
import re
from time import monotonic
from urllib.parse import urlsplit

import nats
from nats import errors as nats_errors
from nats.js import errors as jetstream_errors
from nats.js.api import AckPolicy
from psycopg import DataError

from jammy_b1_settlement.history_store import archive_control_event, quarantine_control_event
from jammy_b1_settlement.inputs import MAX_JSON_BYTES, json_object, required_env
from jammy_b1_settlement.settlement import Blocked, Retryable
from jammy_b1_settlement.store import settlement_connection


logger = logging.getLogger(__name__)
MAX_MESSAGES_PER_CONSUMER = 25
FETCH_TIMEOUT = 2
ACK_TIMEOUT = 5
NATS_NAME = re.compile(r"[A-Za-z0-9_-]+")
QUARANTINE_CODES = {"invalid_control_event", "control_event_conflict", "control_reference_conflict"}
TAKEOVER_SITE = "jammy-b"


def takeover_history_enabled():
    return os.getenv("B1_TAKEOVER_CONTROL_HISTORY_ENABLED", "").strip().lower() == "true"


def archive_pending_history(*, takeover=False):
    """Read the bounded batch configured for this task and return per-stream counts."""
    if takeover and not takeover_history_enabled():
        raise Blocked("takeover_history_disabled", "Enable B takeover history before running its archive")

    url = required_env("B1_CONTROL_HISTORY_NATS_URL")
    dsn = required_env("B1_CONTROL_HISTORY_WRITER_DSN")
    schema = required_env("B1_CONTROL_HISTORY_SCHEMA")
    consumers = json_object(required_env("B1_CONTROL_HISTORY_CONSUMERS"), "invalid_history_consumers")
    domain = os.environ.get("B1_JETSTREAM_DOMAIN") or None
    if not consumers or any(
        not NATS_NAME.fullmatch(stream) or not isinstance(consumer, str) or not NATS_NAME.fullmatch(consumer)
        for stream, consumer in consumers.items()
    ):
        raise Blocked("invalid_history_consumers", "Configure a JSON object of stream and durable consumer names")
    if takeover:
        stream = required_env("B1_TAKEOVER_CONTROL_HISTORY_STREAM")
        consumer = required_env("B1_TAKEOVER_CONTROL_HISTORY_CONSUMER")
        takeover_domain = os.environ.get("B1_TAKEOVER_CONTROL_HISTORY_DOMAIN", "").strip()
        if takeover_domain and not NATS_NAME.fullmatch(takeover_domain):
            raise Blocked("invalid_takeover_history_domain", "Configure a valid JetStream domain for B takeover")
        domain = takeover_domain or domain
        if stream in consumers or not NATS_NAME.fullmatch(stream) or not NATS_NAME.fullmatch(consumer):
            raise Blocked(
                "invalid_takeover_history_consumer",
                "Configure a dedicated B stream and durable consumer outside the regular archive mapping",
            )
        consumers = {stream: consumer}
    try:
        parsed = urlsplit(url)
        if parsed.scheme not in {"nats", "tls"} or not parsed.hostname:
            raise ValueError("Expected a NATS server URL")
    except ValueError:
        raise Blocked("invalid_history_nats_url", "Configure a valid nats:// or tls:// server URL") from None

    user = os.environ.get("B1_CONTROL_HISTORY_NATS_USER")
    password = os.environ.get("B1_CONTROL_HISTORY_NATS_PASSWORD")
    if (user is not None or password is not None) and not (user and password):
        raise Blocked("invalid_history_nats_auth", "Configure both JetStream username and password")

    with settlement_connection(dsn=dsn) as connection:
        return asyncio.run(_archive_history(
            url, domain, consumers, connection, schema, user=user, password=password,
            expected_site=TAKEOVER_SITE if takeover else None,
        ))


def _access_error(error):
    return any(
        reason in str(error).lower()
        for reason in ("permission", "authorization", "authentication", "certificate")
    )


async def _archive_history(url, domain, consumers, connection, schema, *, user=None, password=None,
                           expected_site=None):
    client = None
    access_rejected = False

    async def record_error(error):
        nonlocal access_rejected
        access_rejected |= _access_error(error)

    try:
        client = await nats.connect(
            servers=[url], allow_reconnect=False, connect_timeout=5, error_cb=record_error,
            user=user, password=password,
        )
        jetstream = client.jetstream(domain=domain, timeout=5)
        results = {}
        for stream, consumer in consumers.items():
            before = await jetstream.consumer_info(stream, consumer)
            config = before.config
            if config.ack_policy != AckPolicy.EXPLICIT or config.deliver_subject:
                raise Blocked("invalid_history_consumer", f"{stream}/{consumer} must be a pull consumer with explicit ACK")

            # Bind to a team-provisioned consumer without creating or changing it.
            subscription = await jetstream.pull_subscribe_bind(consumer=consumer, stream=stream)
            counts = dict.fromkeys((
                "inserted_events", "duplicate_events", "quarantined_events", "quarantine_redeliveries",
                "acknowledged_messages", "redelivered_messages", "max_delivery_to_commit_ms",
            ), 0)
            try:
                # Fetch one at a time so queued messages do not spend their ACK window waiting for PostgreSQL.
                for _ in range(MAX_MESSAGES_PER_CONSUMER):
                    try:
                        message, = await subscription.fetch(batch=1, timeout=FETCH_TIMEOUT)
                    except nats_errors.TimeoutError:
                        if access_rejected or not client.is_connected:
                            raise
                        break
                    disposition, commit_ms = await _archive_delivery(
                        connection, schema, stream, message, expected_site=expected_site,
                    )
                    counts[disposition] += 1
                    counts["acknowledged_messages"] += 1
                    counts["redelivered_messages"] += int(message.metadata.num_delivered > 1)
                    counts["max_delivery_to_commit_ms"] = max(counts["max_delivery_to_commit_ms"], commit_ms)
            finally:
                with suppress(nats_errors.ConnectionClosedError, nats_errors.BadSubscriptionError):
                    await subscription.unsubscribe()
            after = await jetstream.consumer_info(stream, consumer)
            if access_rejected:
                raise Blocked("history_jetstream_access_rejected", "Check the archive account's consumer and ACK permissions")
            if before.num_pending and after.num_pending and not counts["acknowledged_messages"]:
                raise Retryable("history_fetch_stalled", f"{stream} still has pending deliveries after an empty fetch")
            results[stream] = {
                **counts,
                "pending_before": before.num_pending,
                "ack_pending_before": before.num_ack_pending,
                "pending_after": after.num_pending,
                "ack_pending_after": after.num_ack_pending,
            }
        return results
    except jetstream_errors.APIError as error:
        if error.code in {408, 429, 500, 502, 503, 504}:
            raise Retryable("history_jetstream_unavailable", "JetStream could not serve this operation yet") from None
        raise Blocked("history_consumer_rejected", f"Check the configured consumer and its permissions (status {error.code})") from None
    except (nats_errors.Error, OSError) as error:
        if access_rejected or _access_error(error):
            raise Blocked("history_jetstream_access_rejected", "Check the archive account's consumer and ACK permissions") from None
        raise Retryable("history_jetstream_unavailable", "JetStream delivery or ACK confirmation could not finish") from None
    finally:
        if client is not None:
            await client.close()


async def _archive_delivery(connection, schema, stream, message, *, expected_site=None):
    metadata = message.metadata
    sequence = metadata.sequence.stream
    if metadata.stream != stream or not 1 <= sequence < 2**63:
        raise Blocked("invalid_history_delivery", f"Unexpected JetStream delivery reference for {stream}")

    started = monotonic()
    error_code = None
    try:
        if len(message.data) > MAX_JSON_BYTES:
            raise Blocked("invalid_control_event", "Control event exceeds its size limit")
        event = json_object(message.data, "invalid_control_event")
        if expected_site is not None and event.get("site_id") != expected_site:
            raise Blocked(
                "unexpected_takeover_history_site",
                f"Expected control events from {expected_site} on {stream}",
            )
        inserted = await asyncio.to_thread(archive_control_event, connection, schema, stream, sequence, event)
        disposition = "inserted_events" if inserted else "duplicate_events"
    except Blocked as error:
        if error.code not in QUARANTINE_CODES:
            raise
        error_code = error.code
    except (DataError, RecursionError):
        error_code = "invalid_control_event"

    if error_code:
        inserted, digest = await asyncio.to_thread(
            quarantine_control_event, connection, schema, stream, sequence, message.data, error_code,
        )
        disposition = "quarantined_events" if inserted else "quarantine_redeliveries"
        if inserted:
            logger.warning("B1_HISTORY_QUARANTINED stream=%s sequence=%s code=%s sha256=%s", stream, sequence, error_code, digest)

    # Both storage paths commit before the broker is told this delivery was handled.
    commit_ms = round((monotonic() - started) * 1000, 2)
    try:
        await message.ack_sync(timeout=ACK_TIMEOUT)
    except (nats_errors.Error, OSError):
        logger.warning("B1_HISTORY_ACK_UNCONFIRMED stream=%s sequence=%s db_committed=true", stream, sequence)
        raise
    return disposition, commit_ms
