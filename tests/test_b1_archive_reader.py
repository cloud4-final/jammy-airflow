from datetime import datetime, timedelta, timezone
from io import BytesIO
import os
import unittest
from unittest.mock import MagicMock, patch

from botocore.exceptions import ClientError
from botocore.utils import InstanceMetadataFetcher

from jammy_b1_settlement.archive_reader import (
    B_SOLAR_ARCHIVE, aws_archive_reader, aws_s3_client, settlement_archive_reader,
)
from jammy_b1_settlement.settlement import Blocked, Retryable


PREFIX = "jammy-meter/jammy-b/raw/profile=solar/dt=2026-12-19/hour=03/"
KEY = PREFIX + "_SEALED-ingest-b.json"
CONFIG = {"B1_AWS_ARCHIVE_PREFIX": PREFIX, "B1_AWS_ARCHIVE_BUCKET": "archive-test-bucket"}


class SettlementArchiveReaderTests(unittest.TestCase):
    @patch("jammy_b1_settlement.archive_reader.aws_archive_reader")
    @patch("jammy_b1_settlement.archive_reader.garage_reader")
    def test_routes_only_canonical_b_keys_to_aws(self, garage, aws):
        garage.return_value.return_value = b"garage"
        aws.return_value.return_value = b"aws"
        read = settlement_archive_reader()
        for legacy_key in ("jammy-a/raw/example", "jammy-a/raw-late/example", "jammy-b/raw/example"):
            self.assertEqual(read(legacy_key, 100), b"garage")
        aws.assert_not_called()
        self.assertEqual(read(KEY, 100), b"aws")
        aws.return_value.assert_called_once_with(KEY, 100)
        garage.assert_called_once()

    @patch.dict(os.environ, CONFIG, clear=True)
    @patch("jammy_b1_settlement.archive_reader.aws_s3_client")
    def test_refuses_another_hour_or_folder_before_opening_client(self, client):
        read = aws_archive_reader()
        for key in (KEY.replace("hour=03", "hour=04"), PREFIX + "nested/file", PREFIX, PREFIX + ".."):
            with self.assertRaisesRegex(Blocked, "outside the configured"):
                read(key, 100)
        client.assert_not_called()

    @patch.dict(os.environ, {**CONFIG, "B1_AWS_ARCHIVE_PREFIX": "jammy-meter/jammy-b/raw/"}, clear=True)
    def test_rejects_broad_configuration(self):
        with self.assertRaisesRegex(Blocked, "exact B AWS archive hours"):
            aws_archive_reader()

    @patch.dict(os.environ, {**CONFIG, "B1_AWS_ARCHIVE_PREFIX": B_SOLAR_ARCHIVE}, clear=True)
    @patch("jammy_b1_settlement.archive_reader.aws_s3_client")
    def test_solar_root_allows_future_hours_but_no_other_archive(self, client):
        get_object = client.return_value.get_object
        get_object.side_effect = lambda **_: {"ContentLength": 3, "Body": BytesIO(b"abc")}
        read = aws_archive_reader()
        future = KEY.replace("2026-12-19/hour=03", "2027-01-01/hour=00")
        for key in (KEY, future):
            self.assertEqual(read(key, 10), b"abc")
            get_object.assert_called_with(Bucket=CONFIG["B1_AWS_ARCHIVE_BUCKET"], Key=key)
        for key in (
            KEY.replace("jammy-b", "jammy-a"),
            KEY.replace("profile=solar", "profile=ess"),
            KEY.replace("/raw/", "/raw-late/"),
            KEY.replace("2026-12-19", "2026-02-30"),
            KEY.replace("hour=03", "hour=24"),
            PREFIX + "nested/file.parquet", PREFIX + ".", B_SOLAR_ARCHIVE + "file.parquet",
        ):
            with self.subTest(key=key), self.assertRaisesRegex(Blocked, "outside the configured"):
                read(key, 10)
        self.assertEqual(get_object.call_count, 2)

    @patch.dict(os.environ, {**CONFIG, "B1_AWS_ARCHIVE_PREFIX": f"{B_SOLAR_ARCHIVE},{PREFIX}"}, clear=True)
    def test_rejects_mixed_root_and_explicit_hours(self):
        with self.assertRaisesRegex(Blocked, "exact B AWS archive hours"):
            aws_archive_reader()

    @patch.dict(os.environ, CONFIG, clear=True)
    @patch("jammy_b1_settlement.archive_reader.aws_s3_client")
    def test_reads_two_approved_hours_and_refuses_the_next_hour(self, client):
        second = PREFIX.replace("hour=03", "hour=04")
        os.environ["B1_AWS_ARCHIVE_PREFIX"] = f"{PREFIX},{second}"
        get_object = client.return_value.get_object
        get_object.side_effect = lambda **_: {"ContentLength": 3, "Body": BytesIO(b"abc")}
        read = aws_archive_reader()
        for prefix in (PREFIX, second):
            for key in ("_SEALED-ingest-b.json", "ingest-b-1-2.manifest.json", "ingest-b-1-2.parquet"):
                self.assertEqual(read(prefix + key, 10), b"abc")
                get_object.assert_called_with(Bucket=CONFIG["B1_AWS_ARCHIVE_BUCKET"], Key=prefix + key)
        for key in (KEY.replace("hour=03", "hour=05"), second + "nested/file"):
            with self.assertRaisesRegex(Blocked, "outside the configured"):
                read(key, 10)
        self.assertEqual(get_object.call_count, 6)
        client.assert_called_once()

    @patch.dict(os.environ, {}, clear=True)
    def test_requires_deployment_configuration_for_aws(self):
        with self.assertRaisesRegex(Blocked, "B1_AWS_ARCHIVE_PREFIX"):
            settlement_archive_reader()(KEY, 100)

    @patch.dict(os.environ, CONFIG, clear=True)
    @patch("jammy_b1_settlement.archive_reader.aws_s3_client")
    def test_reuses_client_and_reads_bounded_objects(self, client):
        reply = client.return_value.get_object
        read = aws_archive_reader()
        for size, content, expected in (
            (3, b"abc", b"abc"),
            (5, b"abcde", Blocked),
            (3, b"abcde", Blocked),
            (3, b"ab", Retryable),
        ):
            with self.subTest(size=size, actual=len(content)):
                body = BytesIO(content)
                reply.return_value = {"ContentLength": size, "Body": body}
                if isinstance(expected, bytes):
                    self.assertEqual(read(KEY, 4), expected)
                else:
                    with self.assertRaises(expected):
                        read(KEY, 4)
                self.assertTrue(body.closed)
        reply.assert_called_with(Bucket=CONFIG["B1_AWS_ARCHIVE_BUCKET"], Key=KEY)
        client.assert_called_once()

    @patch.dict(os.environ, CONFIG, clear=True)
    @patch("jammy_b1_settlement.archive_reader.aws_s3_client")
    def test_reports_denied_and_retryable_object_reads_without_fallback(self, client):
        read = settlement_archive_reader()
        for status, code, expected in (
            (403, "AccessDenied", Blocked),
            (404, "NoSuchBucket", Blocked),
            (404, "NoSuchKey", Retryable),
            (503, "SlowDown", Retryable),
        ):
            with self.subTest(status=status, code=code):
                client.return_value.get_object.side_effect = ClientError(
                    {"ResponseMetadata": {"HTTPStatusCode": status}, "Error": {"Code": code}}, "GetObject"
                )
                with self.assertRaises(expected):
                    read(KEY, 100)

    def test_aws_client_ignores_garage_credentials_endpoint_and_ca(self):
        credentials = {
            "role_name": "reader",
            "access_key": "aws-session-id",
            "secret_key": "synthetic-secret",
            "token": "synthetic-session-token",
            "expiry_time": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
        }
        with patch.dict(os.environ, {
            "AWS_ACCESS_KEY_ID": "garage-access",
            "AWS_SECRET_ACCESS_KEY": "garage-secret",
            "AWS_ENDPOINT_URL_S3": "https://garage.invalid",
            "AWS_CA_BUNDLE": "/garage-ca.crt",
        }, clear=True), patch.object(
            InstanceMetadataFetcher, "retrieve_iam_role_credentials", MagicMock(return_value=credentials)
        ) as fetch:
            client = aws_s3_client()
            try:
                signer = client._request_signer._credentials
                self.assertEqual(signer.access_key, "aws-session-id")
                self.assertEqual(signer.token, "synthetic-session-token")
                self.assertEqual(client.meta.endpoint_url, "https://s3.ap-northeast-2.amazonaws.com")
                self.assertIs(client._endpoint.http_session._verify, True)
                fetch.assert_called_once()
            finally:
                client.close()


if __name__ == "__main__":
    unittest.main()
