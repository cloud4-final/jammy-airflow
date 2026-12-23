import unittest
from types import SimpleNamespace

from tools.render_b1_archive_upgrade import B_SOLAR_ARCHIVE, build_overlay


class B1ArchiveRolloutTest(unittest.TestCase):
    def setUp(self):
        self.args = SimpleNamespace(
            archive_hour=["2026-12-19T03"],
            expected_archive_hour=None,
            expected_all_b_solar_hours=False,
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

    def test_rotating_installed_hour_replaces_only_the_verified_scope(self):
        previous = {
            "executor": "LocalExecutor",
            **build_overlay(
                {
                    "executor": "LocalExecutor",
                    "scheduler": {"env": [{"name": "B1_GARAGE_REGION", "value": "garage"}]},
                },
                self.args,
            ),
        }
        self.args.expected_archive_hour = ["2026-12-19T03"]
        self.args.archive_hour = ["2026-12-20T04"]
        updated = build_overlay(previous, self.args)
        self.assertEqual(updated["images"], previous["images"])
        self.assertEqual(updated["scheduler"]["extraVolumes"], previous["scheduler"]["extraVolumes"])
        self.assertEqual(updated["scheduler"]["extraInitContainers"], previous["scheduler"]["extraInitContainers"])
        self.assertEqual(updated["scheduler"]["env"][:-1], previous["scheduler"]["env"][:-1])
        self.assertEqual(
            updated["scheduler"]["env"][-1],
            {
                "name": "B1_AWS_ARCHIVE_PREFIX",
                "value": "jammy-meter/jammy-b/raw/profile=solar/dt=2026-12-20/hour=04/",
            },
        )
        self.assertTrue(previous["scheduler"]["env"][-1]["value"].endswith("hour=03/"))
        with self.assertRaisesRegex(ValueError, "do not match --expected-archive-hour"):
            build_overlay({"executor": "LocalExecutor", **updated}, self.args)
        with self.assertRaisesRegex(ValueError, "do not match --expected-archive-hour"):
            build_overlay({"executor": "LocalExecutor"}, self.args)

    def test_rotating_multiple_hours_requires_the_entire_installed_scope(self):
        self.args.archive_hour = ["2026-12-20T00", "2026-12-19T23"]
        previous = {"executor": "LocalExecutor", **build_overlay(
            {"executor": "LocalExecutor"}, self.args
        )}
        prefix = "jammy-meter/jammy-b/raw/profile=solar/"
        self.assertEqual(
            previous["scheduler"]["env"][-1]["value"],
            prefix + "dt=2026-12-19/hour=23/," + prefix + "dt=2026-12-20/hour=00/",
        )
        self.args.archive_hour = ["2026-12-19T23"]
        self.args.expected_archive_hour = ["2026-12-20T00"]
        with self.assertRaisesRegex(ValueError, "do not match --expected-archive-hour"):
            build_overlay(previous, self.args)
        self.args.expected_archive_hour.append("2026-12-19T23")
        updated = build_overlay(previous, self.args)
        self.assertEqual(updated["scheduler"]["env"][-1]["value"], prefix + "dt=2026-12-19/hour=23/")

    def test_invalid_hour_or_host_network_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "private Pod network"):
            build_overlay({"executor": "LocalExecutor", "scheduler": {"hostNetwork": True}}, self.args)
        self.args.archive_hour = ["2026-12-19T24"]
        with self.assertRaises(ValueError):
            build_overlay({"executor": "LocalExecutor"}, self.args)

    def test_enabling_solar_scope_preserves_other_settings_and_can_be_reverted(self):
        base = {"executor": "LocalExecutor"}
        previous = build_overlay(base, self.args)
        self.args.expected_archive_hour = self.args.archive_hour
        self.args.archive_hour = None
        expanded = build_overlay({**base, **previous}, self.args)
        self.assertEqual(expanded["scheduler"]["env"][-1]["value"], B_SOLAR_ARCHIVE)
        self.assertEqual(expanded["scheduler"]["extraInitContainers"], previous["scheduler"]["extraInitContainers"])
        self.args.archive_hour = self.args.expected_archive_hour
        self.args.expected_archive_hour = None
        self.args.expected_all_b_solar_hours = True
        with self.assertRaisesRegex(ValueError, "deployed B archive hours do not match"):
            build_overlay({**base, **previous}, self.args)
        self.assertEqual(build_overlay({**base, **expanded}, self.args), previous)
