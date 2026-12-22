from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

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
        def unavailable(event):
            attempted.append(event)
            raise TimeoutError()

        with self.assertRaises(TimeoutError):
            outbox.flush(self.path, unavailable)
        self.assertEqual(outbox.pending(self.path)[0], 1)

        delivered = []
        def recover(event):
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
            outbox.flush(self.path, lambda _: {**RESOLVED, "unresolvedJobs": ["b1_settlement"]})
        self.assertEqual(outbox.pending(self.path)[0], 1)
