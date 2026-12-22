from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from jammy_b1_settlement import lineage_outbox as outbox


SETTINGS = {
    "B1_LINEAGE_GARAGE_NAMESPACE": "s3://meter",
    "B1_LINEAGE_AWS_NAMESPACE": "s3://closure",
    "B1_LINEAGE_POSTGRES_NAMESPACE": "postgres://b1",
    "B1_LINEAGE_OUTPUT_NAME": "settlement.results",
}
RESULT = {
    "input_id": "sha256:sample",
    "details": {"inputs": {
        "seal_sha256": {"jammy-a/raw/_SEALED.json": "seal-proof"},
        "parquet_sha256": {"jammy-meter/jammy-b/raw/rows.parquet": "rows-proof"},
    }},
}
RESOLVED = {"status": "success", "unresolvedDatasets": [], "unresolvedJobs": []}


class LineageOutboxTest(TestCase):
    def setUp(self):
        home = TemporaryDirectory()
        self.addCleanup(home.cleanup)
        self.path = Path(home.name) / "outbox.sqlite"
        settings = patch.dict("os.environ", SETTINGS, clear=True)
        settings.start()
        self.addCleanup(settings.stop)

    def test_disabled_does_not_make_database(self):
        self.assertIsNone(outbox.enabled_path())
        self.assertFalse(self.path.exists())

    def test_persistent_retry_and_no_extra_delivery(self):
        self.assertEqual(outbox.enqueue(self.path, RESULT), 1)
        self.assertEqual(outbox.enqueue(self.path, RESULT), 0)

        attempted = []
        def unavailable(event, **kwargs):
            attempted.append(event)
            raise TimeoutError()

        with self.assertRaises(TimeoutError):
            outbox.flush(self.path, unavailable)
        self.assertEqual(outbox.pending(self.path)[0], 1)

        delivered = []
        def recover(event, **kwargs):
            delivered.append(event)
            return RESOLVED

        self.assertEqual(outbox.flush(self.path, recover), 1)
        self.assertEqual(outbox.flush(self.path, recover), 0)
        self.assertEqual(delivered, attempted)
        [event] = delivered
        self.assertEqual({item["namespace"] for item in event["inputs"]}, {"s3://meter", "s3://closure"})
        self.assertEqual(event["outputs"], [{"name": "settlement.results", "namespace": "postgres://b1"}])
        self.assertEqual(outbox.pending(self.path), (0, 0))

    def test_unresolved_catalog_response_keeps_item_pending(self):
        outbox.enqueue(self.path, RESULT)
        with self.assertRaisesRegex(ValueError, "unresolved"):
            outbox.flush(self.path, lambda _, **kwargs: {**RESOLVED, "unresolvedJobs": ["b1_settlement"]})
        self.assertEqual(outbox.pending(self.path)[0], 1)


    def test_enqueue_can_commit_while_catalog_reply_is_pending(self):
        outbox.enqueue(self.path, RESULT)
        started, unblock = Event(), Event()

        def slow_reply(event, **kwargs):
            started.set()
            if not unblock.wait(timeout=8):
                raise AssertionError("test did not release the catalog response")
            return RESOLVED

        with ThreadPoolExecutor(max_workers=1) as pool:
            delivery = pool.submit(outbox.flush, self.path, slow_reply)
            try:
                self.assertTrue(started.wait(timeout=5))
                self.assertEqual(outbox.enqueue(self.path, {**RESULT, "input_id": "sha256:next"}), 1)
            finally:
                unblock.set()
            self.assertEqual(delivery.result(timeout=5), 1)
        self.assertEqual(outbox.pending(self.path)[0], 1)

    def test_unresolved_item_does_not_block_the_next_item(self):
        def queue_item(name, queued_at):
            with patch("jammy_b1_settlement.lineage_outbox.time.time", return_value=queued_at):
                outbox.enqueue(self.path, {**RESULT, "input_id": name})

        queue_item("sha256:unresolved", 1)
        queue_item("sha256:valid", 2)
        replies = []

        def catalog_reply(event, **kwargs):
            replies.append(event["run"]["runId"])
            if len(replies) == 1:
                return {**RESOLVED, "unresolvedDatasets": ["missing"]}
            return RESOLVED

        with self.assertRaisesRegex(ValueError, "unresolved"):
            outbox.flush(self.path, catalog_reply)
        self.assertEqual(len(replies), 2)
        self.assertEqual(outbox.pending(self.path)[0], 1)

    def test_delivery_stops_at_twenty_seconds(self):
        for number in range(7):
            outbox.enqueue(self.path, {**RESULT, "input_id": f"sha256:{number}"})
        elapsed, deadlines = 0.0, []

        def catalog_reply(event, *, timeout=5):
            nonlocal elapsed
            deadlines.append(timeout)
            elapsed += min(timeout, 4.5)
            return RESOLVED

        with patch("jammy_b1_settlement.lineage_outbox.time.monotonic", side_effect=lambda: elapsed):
            self.assertEqual(outbox.flush(self.path, catalog_reply), 5)
        self.assertEqual(deadlines, [5, 5, 5, 5, 2])
        self.assertEqual(elapsed, 20)
        self.assertEqual(outbox.pending(self.path)[0], 2)


    def test_http_item_rejection_preserves_the_item_and_delivers_the_next(self):
        self.enqueue_pair()

        rejected = HTTPError("https://catalog.invalid", 422, "unregistered", None, None)
        with patch.object(outbox, "send_to_catalog", side_effect=[rejected, RESOLVED]) as send:
            with self.assertRaisesRegex(ValueError, "1 unresolved"):
                outbox.flush(self.path, send)
            self.assertEqual(send.call_count, 2)
        self.assertEqual(outbox.pending(self.path)[0], 1)

    def test_transport_error_stops_delivery_at_first_failure(self):
        self.enqueue_pair()
        with patch.object(outbox, "send_to_catalog", side_effect=URLError("catalog unreachable")) as send:
            with self.assertRaises(URLError):
                outbox.flush(self.path, send)
            self.assertEqual(send.call_count, 1)
        self.assertEqual(outbox.pending(self.path)[0], 2)

    def enqueue_pair(self):
        for order in (1, 2):
            with patch("jammy_b1_settlement.lineage_outbox.time.time", return_value=order):
                outbox.enqueue(self.path, {**RESULT, "input_id": f"sha256:{order}"})
