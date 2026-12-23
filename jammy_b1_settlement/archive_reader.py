"""Route approved B solar archive objects to S3 and preserve Garage reads."""

import os

from jammy_b1_settlement.inputs import garage_reader, required_env
from jammy_b1_settlement.settlement import Blocked, Retryable, archive_hour


B_AWS_ROOT = "jammy-meter/jammy-b/raw/"
B_SOLAR_ARCHIVE = B_AWS_ROOT + "profile=solar/"


def b_solar_hour(key):
    if not key.startswith(B_SOLAR_ARCHIVE) or key[len(B_SOLAR_ARCHIVE):].count("/") != 2:
        return False
    try:
        archive_hour(key)
    except ValueError:
        return False
    return True


def aws_s3_client():
    import boto3
    from botocore.config import Config
    from botocore.credentials import CredentialResolver, InstanceMetadataProvider
    from botocore.exceptions import BotoCoreError
    from botocore.session import Session
    from botocore.utils import InstanceMetadataFetcher

    # A task and its Roles Anywhere helper share one Pod. Give this S3 client
    # its own credential chain because the task also holds Garage credentials.
    provider = InstanceMetadataProvider(
        InstanceMetadataFetcher(
            base_url="http://127.0.0.1:9911/",
            timeout=2,
            num_attempts=2,
            env={},
            config={"ec2_metadata_v1_disabled": True},
        )
    )
    try:
        session = Session()
        session.register_component("credential_provider", CredentialResolver([provider]))
        aws = boto3.Session(botocore_session=session)
        return aws.client(
            "s3",
            region_name="ap-northeast-2",
            verify=True,
            config=Config(
                ignore_configured_endpoint_urls=True,
                connect_timeout=5,
                read_timeout=15,
                retries={"total_max_attempts": 1},
            ),
        )
    except BotoCoreError:
        raise Blocked("aws_archive_configuration", "Could not configure the B archive S3 client") from None


def aws_archive_reader():
    from botocore.exceptions import (
        BotoCoreError, ClientError, ConnectionError, HTTPClientError, IncompleteReadError,
        NoCredentialsError, SSLError,
    )

    scopes = frozenset(required_env("B1_AWS_ARCHIVE_PREFIX").split(","))
    bucket = required_env("B1_AWS_ARCHIVE_BUCKET")
    allow_b_solar_hours = scopes == {B_SOLAR_ARCHIVE}
    if not allow_b_solar_hours and not all(
        scope.endswith("/") and b_solar_hour(scope + "_SEALED-scope.json") for scope in scopes
    ):
        raise Blocked("aws_archive_scope", "Configure exact B AWS archive hours or the B solar archive root")
    client = None

    def read(key, limit):
        nonlocal client
        parent, _, name = key.rpartition("/")
        allowed = b_solar_hour(key) if allow_b_solar_hours else parent + "/" in scopes
        if not allowed or name in ("", ".", ".."):
            raise Blocked("aws_archive_scope", "B archive object is outside the configured S3 hours")
        try:
            if client is None:
                client = aws_s3_client()
            reply = client.get_object(Bucket=bucket, Key=key)
            with reply["Body"] as body:
                if reply["ContentLength"] > limit:
                    raise Blocked("aws_archive_object_too_large", "S3 object exceeds the archive size limit")
                raw = body.read(limit + 1)
                if len(raw) > limit:
                    raise Blocked("aws_archive_object_too_large", "S3 object exceeds the archive size limit")
                if len(raw) != reply["ContentLength"]:
                    raise Retryable("aws_archive_incomplete_read", "S3 response did not contain the complete object")
                return raw
        except ClientError as error:
            status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            code = error.response.get("Error", {}).get("Code")
            if status == 404 and code != "NoSuchBucket":
                raise Retryable("aws_archive_object_unavailable", f"Sealed B input is not available: {key}") from None
            if status in (408, 429) or (type(status) is int and status >= 500):
                raise Retryable("aws_archive_unavailable", f"S3 could not serve the input (HTTP {status})") from None
            raise Blocked("aws_archive_access_rejected", f"S3 rejected the B archive read (HTTP {status})") from None
        except SSLError:
            raise Blocked("aws_archive_tls_error", "S3 TLS verification failed") from None
        except (ConnectionError, HTTPClientError, IncompleteReadError, NoCredentialsError):
            raise Retryable("aws_archive_unavailable", "S3 or its credential helper is temporarily unavailable") from None
        except BotoCoreError:
            raise Blocked("aws_archive_configuration", "B archive credentials or client configuration failed") from None

    return read


def settlement_archive_reader():
    garage = aws = None

    def read(key, limit):
        nonlocal garage, aws
        if key.startswith(B_AWS_ROOT):
            if aws is None:
                aws = aws_archive_reader()
            return aws(key, limit)
        if garage is None:
            garage = garage_reader()
        return garage(key, limit)

    return read
