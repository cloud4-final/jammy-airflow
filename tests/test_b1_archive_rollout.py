import unittest
from types import SimpleNamespace

from tools.render_b1_archive_upgrade import build_overlay


class B1ArchiveRolloutTest(unittest.TestCase):
    def setUp(self):
        self.args = SimpleNamespace(
            archive_hour="2026-12-19T03",
            airflow_digest="sha256:" + "a" * 64,
            helper_digest="sha256:" + "b" * 64,
            role_arn="arn:aws:iam::000000000000:role/jammy-airflow-reader-b1",
            trust_anchor_arn=(
                "arn:aws:rolesanywhere:ap-northeast-2:000000000000:"
                "trust-anchor/00000000-0000-0000-0000-000000000001"
            ),
            profile_arn=(
                "arn:aws:rolesanywhere:ap-northeast-2:000000000000:"
                "profile/00000000-0000-0000-0000-000000000002"
            ),
        )

    def test_merge_keeps_garage_and_initialization_entries(self):
        existing = {
            "executor": "LocalExecutor",
            "scheduler": {
                "env": [{"name": "B1_GARAGE_REGION", "value": "garage"}],
                "extraVolumes": [{"name": "garage-ca", "configMap": {"name": "garage"}}],
                "extraInitContainers": [{"name": "prepare", "image": "fixture"}],
            },
        }
        overlay = build_overlay(existing, self.args)
        scheduler = overlay["scheduler"]
        for field in ("env", "extraVolumes", "extraInitContainers"):
            self.assertEqual(existing["scheduler"][field][0], scheduler[field][0])
        self.assertEqual(scheduler["extraInitContainers"][1]["volumeMounts"][0]["name"], "aws-archive-reader")
        self.assertEqual(overlay, build_overlay({"executor": "LocalExecutor", **overlay}, self.args))

    def test_conflicting_hour_is_not_overwritten(self):
        existing = {
            "executor": "LocalExecutor",
            "scheduler": {"env": [{"name": "B1_AWS_ARCHIVE_PREFIX", "value": "different"}]},
        }
        with self.assertRaisesRegex(ValueError, "different entry"):
            build_overlay(existing, self.args)

    def test_invalid_hour_or_host_network_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "private Pod network"):
            build_overlay({"executor": "LocalExecutor", "scheduler": {"hostNetwork": True}}, self.args)
        self.args.archive_hour = "2026-12-19T24"
        with self.assertRaises(ValueError):
            build_overlay({"executor": "LocalExecutor"}, self.args)
