"""Run an S3 Object Lock enforcement matrix against an existing lock bucket.

The bucket must have Object Lock and versioning enabled. Each case uses a fresh
key. COMPLIANCE versions cannot be removed before their retention date, so use
a dedicated test bucket or prefix and a suitably short --retain-minutes value.
"""

import argparse
import json
import re
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

import boto3
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.exceptions import ClientError
from botocore.httpsession import URLLib3Session


PROTECTED_ERROR_CODES = {
    "AccessDenied",
    "InvalidRequest",
    "MethodNotAllowed",
    "ObjectLockConfigurationNotAllowedError",
}


@dataclass
class Result:
    name: str
    status: str
    detail: str


class SkipCase(Exception):
    pass


class ObjectLockMatrix:
    def __init__(
        self,
        credentials: dict,
        bucket: str,
        prefix: str,
        retain_minutes: int,
        require_default_encryption: bool = False,
    ):
        self.credentials = credentials
        self.bucket = bucket
        self.prefix = prefix.rstrip("/")
        self.retain_delta = timedelta(minutes=retain_minutes)
        self.require_default_encryption = require_default_encryption
        self.client = make_client(credentials)
        self.results: list[Result] = []
        self.created: list[tuple[str, str]] = []

    def key(self, label: str) -> str:
        return f"{self.prefix}/{label}-{uuid.uuid4().hex[:10]}"

    def retain_at(self, multiplier: float = 1.0) -> datetime:
        return datetime.now(timezone.utc) + self.retain_delta * multiplier

    def create_retained(self, label: str, mode: str = "GOVERNANCE") -> tuple[str, str]:
        key = self.key(label)
        response = self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=f"original-{label}".encode(),
            ObjectLockMode=mode,
            ObjectLockRetainUntilDate=self.retain_at(2),
        )
        version_id = require_version_id(response)
        self.assert_default_encryption(key, version_id)
        self.created.append((key, version_id))
        return key, version_id

    def create_held(self, label: str) -> tuple[str, str]:
        key = self.key(label)
        response = self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=f"original-{label}".encode(),
            ObjectLockLegalHoldStatus="ON",
        )
        version_id = require_version_id(response)
        self.assert_default_encryption(key, version_id)
        self.created.append((key, version_id))
        return key, version_id

    def assert_default_encryption(self, key: str, version_id: str) -> None:
        if not self.require_default_encryption:
            return
        response = self.client.head_object(
            Bucket=self.bucket, Key=key, VersionId=version_id
        )
        if not response.get("ServerSideEncryption"):
            raise AssertionError(
                f"{key} version {version_id} did not report server-side encryption"
            )

    def run_case(self, name: str, case) -> None:
        try:
            detail = case()
            self.results.append(Result(name, "PASS", detail or ""))
        except SkipCase as exc:
            self.results.append(Result(name, "SKIP", str(exc)))
        except AssertionError as exc:
            self.results.append(Result(name, "FAIL", str(exc)))
        except Exception as exc:
            self.results.append(Result(name, "FAIL", f"{type(exc).__name__}: {exc}"))

    def skip(self, name: str, detail: str) -> None:
        self.results.append(Result(name, "SKIP", detail))

    def expect_protected(self, operation, label: str) -> ClientError:
        try:
            operation()
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            assert code in PROTECTED_ERROR_CODES or status in (403, 409), (
                f"{label}: unexpected rejection HTTP {status}, code={code}"
            )
            return exc
        raise AssertionError(f"{label}: operation unexpectedly succeeded")

    def governance_extend(self) -> str:
        key, version_id = self.create_retained("gov-extend")
        target = self.retain_at(3)
        self.client.put_object_retention(
            Bucket=self.bucket,
            Key=key,
            VersionId=version_id,
            Retention={"Mode": "GOVERNANCE", "RetainUntilDate": target},
        )
        actual = get_retention(self.client, self.bucket, key, version_id)
        assert actual.get("Mode") == "GOVERNANCE"
        assert same_instant(actual.get("RetainUntilDate"), target)
        return "extended without bypass"

    def governance_shorten_without_bypass(self) -> str:
        key, version_id = self.create_retained("gov-shorten-no-bypass")
        before = snapshot(self.client, self.bucket, key, version_id)
        self.expect_protected(
            lambda: self.client.put_object_retention(
                Bucket=self.bucket,
                Key=key,
                VersionId=version_id,
                Retention={
                    "Mode": "GOVERNANCE",
                    "RetainUntilDate": self.retain_at(),
                },
            ),
            "shorten GOVERNANCE retention without bypass",
        )
        assert snapshot(self.client, self.bucket, key, version_id) == before
        return "rejected and unchanged"

    def governance_shorten_with_bypass(self) -> str:
        key, version_id = self.create_retained("gov-shorten-bypass")
        target = self.retain_at()
        self.client.put_object_retention(
            Bucket=self.bucket,
            Key=key,
            VersionId=version_id,
            Retention={"Mode": "GOVERNANCE", "RetainUntilDate": target},
            BypassGovernanceRetention=True,
        )
        actual = get_retention(self.client, self.bucket, key, version_id)
        assert same_instant(actual.get("RetainUntilDate"), target)
        return "shortened with bypass"

    def governance_delete_without_bypass(self) -> str:
        key, version_id = self.create_retained("gov-delete-no-bypass")
        self.expect_protected(
            lambda: self.client.delete_object(
                Bucket=self.bucket, Key=key, VersionId=version_id
            ),
            "delete GOVERNANCE version without bypass",
        )
        assert version_exists(self.client, self.bucket, key, version_id)
        return "rejected; version remains"

    def governance_delete_with_bypass(self) -> str:
        key, version_id = self.create_retained("gov-delete-bypass")
        self.client.delete_object(
            Bucket=self.bucket,
            Key=key,
            VersionId=version_id,
            BypassGovernanceRetention=True,
        )
        assert not version_exists(self.client, self.bucket, key, version_id)
        self.created.remove((key, version_id))
        return "deleted with bypass"

    def governance_raw_overwrite_without_bypass(self) -> str:
        key, version_id = self.create_retained("gov-raw-no-bypass")
        before = snapshot(self.client, self.bucket, key, version_id)
        status, text = raw_version_put(
            self.credentials,
            self.bucket,
            key,
            version_id,
            b"forbidden-overwrite",
            "GOVERNANCE",
            self.retain_at(),
            bypass=False,
        )
        after = snapshot(self.client, self.bucket, key, version_id)
        assert after == before, (
            "target version body or retention changed"
        )
        skip_unsupported_version_target(status, text)
        assert status in (403, 409), response_summary(status, text)
        return f"HTTP {status}; version unchanged"

    def governance_raw_overwrite_with_bypass(self) -> str:
        key, version_id = self.create_retained("gov-raw-bypass")
        before = snapshot(self.client, self.bucket, key, version_id)
        target = self.retain_at()
        status, text = raw_version_put(
            self.credentials,
            self.bucket,
            key,
            version_id,
            b"allowed-overwrite",
            "GOVERNANCE",
            target,
            bypass=True,
        )
        if is_unsupported_version_target(status, text):
            assert snapshot(self.client, self.bucket, key, version_id) == before
            skip_unsupported_version_target(status, text)
        assert status == 200, response_summary(status, text)
        after = snapshot(self.client, self.bucket, key, version_id)
        assert after["body"] == b"allowed-overwrite"
        assert same_instant(after["retain_until"], target)
        return "HTTP 200; body and retention changed with bypass"

    def governance_upgrade_to_compliance(self) -> str:
        key, version_id = self.create_retained("gov-upgrade-compliance")
        target = self.retain_at(3)
        self.client.put_object_retention(
            Bucket=self.bucket,
            Key=key,
            VersionId=version_id,
            Retention={"Mode": "COMPLIANCE", "RetainUntilDate": target},
            BypassGovernanceRetention=True,
        )
        actual = get_retention(self.client, self.bucket, key, version_id)
        assert actual.get("Mode") == "COMPLIANCE"
        assert same_instant(actual.get("RetainUntilDate"), target)
        return "mode strengthened to COMPLIANCE with bypass"

    def compliance_extend(self) -> str:
        key, version_id = self.create_retained("compliance-extend", "COMPLIANCE")
        target = self.retain_at(3)
        self.client.put_object_retention(
            Bucket=self.bucket,
            Key=key,
            VersionId=version_id,
            Retention={"Mode": "COMPLIANCE", "RetainUntilDate": target},
        )
        actual = get_retention(self.client, self.bucket, key, version_id)
        assert same_instant(actual.get("RetainUntilDate"), target)
        return "extended without bypass"

    def compliance_shorten(self, bypass: bool) -> str:
        label = "compliance-shorten-bypass" if bypass else "compliance-shorten"
        key, version_id = self.create_retained(label, "COMPLIANCE")
        before = snapshot(self.client, self.bucket, key, version_id)
        kwargs = {
            "Bucket": self.bucket,
            "Key": key,
            "VersionId": version_id,
            "Retention": {
                "Mode": "COMPLIANCE",
                "RetainUntilDate": self.retain_at(),
            },
        }
        if bypass:
            kwargs["BypassGovernanceRetention"] = True
        self.expect_protected(
            lambda: self.client.put_object_retention(**kwargs),
            f"shorten COMPLIANCE retention (bypass={bypass})",
        )
        assert snapshot(self.client, self.bucket, key, version_id) == before
        return "rejected and unchanged"

    def compliance_downgrade(self) -> str:
        key, version_id = self.create_retained("compliance-downgrade", "COMPLIANCE")
        before = snapshot(self.client, self.bucket, key, version_id)
        self.expect_protected(
            lambda: self.client.put_object_retention(
                Bucket=self.bucket,
                Key=key,
                VersionId=version_id,
                Retention={
                    "Mode": "GOVERNANCE",
                    "RetainUntilDate": self.retain_at(3),
                },
                BypassGovernanceRetention=True,
            ),
            "change COMPLIANCE to GOVERNANCE",
        )
        assert snapshot(self.client, self.bucket, key, version_id) == before
        return "mode downgrade rejected"

    def compliance_delete(self, bypass: bool) -> str:
        label = "compliance-delete-bypass" if bypass else "compliance-delete"
        key, version_id = self.create_retained(label, "COMPLIANCE")
        kwargs = {"Bucket": self.bucket, "Key": key, "VersionId": version_id}
        if bypass:
            kwargs["BypassGovernanceRetention"] = True
        self.expect_protected(
            lambda: self.client.delete_object(**kwargs),
            f"delete COMPLIANCE version (bypass={bypass})",
        )
        assert version_exists(self.client, self.bucket, key, version_id)
        return "rejected; version remains"

    def compliance_raw_overwrite(self, bypass: bool) -> str:
        label = "compliance-raw-bypass" if bypass else "compliance-raw"
        key, version_id = self.create_retained(label, "COMPLIANCE")
        before = snapshot(self.client, self.bucket, key, version_id)
        status, text = raw_version_put(
            self.credentials,
            self.bucket,
            key,
            version_id,
            b"forbidden-overwrite",
            "COMPLIANCE",
            self.retain_at(),
            bypass=bypass,
        )
        after = snapshot(self.client, self.bucket, key, version_id)
        assert after == before
        skip_unsupported_version_target(status, text)
        assert status in (403, 409), response_summary(status, text)
        return f"HTTP {status}; version unchanged"

    def legal_hold_delete(self, bypass: bool) -> str:
        label = "hold-delete-bypass" if bypass else "hold-delete"
        key, version_id = self.create_held(label)
        kwargs = {"Bucket": self.bucket, "Key": key, "VersionId": version_id}
        if bypass:
            kwargs["BypassGovernanceRetention"] = True
        self.expect_protected(
            lambda: self.client.delete_object(**kwargs),
            f"delete legal-held version (bypass={bypass})",
        )
        assert get_legal_hold(self.client, self.bucket, key, version_id) == "ON"
        assert version_exists(self.client, self.bucket, key, version_id)
        return "rejected; legal hold remains ON"

    def legal_hold_release_then_delete(self) -> str:
        key, version_id = self.create_held("hold-release-delete")
        self.client.put_object_legal_hold(
            Bucket=self.bucket,
            Key=key,
            VersionId=version_id,
            LegalHold={"Status": "OFF"},
        )
        self.client.delete_object(Bucket=self.bucket, Key=key, VersionId=version_id)
        assert not version_exists(self.client, self.bucket, key, version_id)
        self.created.remove((key, version_id))
        return "OFF allowed version deletion"

    def legal_hold_and_governance(self) -> str:
        key, version_id = self.create_retained("hold-and-governance")
        self.client.put_object_legal_hold(
            Bucket=self.bucket,
            Key=key,
            VersionId=version_id,
            LegalHold={"Status": "ON"},
        )
        self.expect_protected(
            lambda: self.client.delete_object(
                Bucket=self.bucket,
                Key=key,
                VersionId=version_id,
                BypassGovernanceRetention=True,
            ),
            "bypass GOVERNANCE while legal hold is ON",
        )
        self.client.put_object_legal_hold(
            Bucket=self.bucket,
            Key=key,
            VersionId=version_id,
            LegalHold={"Status": "OFF"},
        )
        self.expect_protected(
            lambda: self.client.delete_object(
                Bucket=self.bucket, Key=key, VersionId=version_id
            ),
            "delete GOVERNANCE version after releasing hold without bypass",
        )
        self.client.delete_object(
            Bucket=self.bucket,
            Key=key,
            VersionId=version_id,
            BypassGovernanceRetention=True,
        )
        assert not version_exists(self.client, self.bucket, key, version_id)
        self.created.remove((key, version_id))
        return "both protections enforced independently"

    def legal_hold_and_compliance(self) -> str:
        key, version_id = self.create_retained("hold-and-compliance", "COMPLIANCE")
        self.client.put_object_legal_hold(
            Bucket=self.bucket,
            Key=key,
            VersionId=version_id,
            LegalHold={"Status": "ON"},
        )
        self.expect_protected(
            lambda: self.client.delete_object(
                Bucket=self.bucket,
                Key=key,
                VersionId=version_id,
                BypassGovernanceRetention=True,
            ),
            "delete COMPLIANCE version while legal hold is ON",
        )
        self.client.put_object_legal_hold(
            Bucket=self.bucket,
            Key=key,
            VersionId=version_id,
            LegalHold={"Status": "OFF"},
        )
        self.expect_protected(
            lambda: self.client.delete_object(
                Bucket=self.bucket,
                Key=key,
                VersionId=version_id,
                BypassGovernanceRetention=True,
            ),
            "delete COMPLIANCE version after releasing legal hold",
        )
        assert version_exists(self.client, self.bucket, key, version_id)
        return "releasing hold did not weaken COMPLIANCE retention"

    def legal_hold_raw_overwrite(self, bypass: bool) -> str:
        label = "hold-raw-bypass" if bypass else "hold-raw"
        key, version_id = self.create_held(label)
        before = self.client.get_object(
            Bucket=self.bucket, Key=key, VersionId=version_id
        )["Body"].read()
        status, text = raw_version_put(
            self.credentials,
            self.bucket,
            key,
            version_id,
            b"forbidden-overwrite",
            "GOVERNANCE",
            self.retain_at(),
            bypass=bypass,
        )
        after = self.client.get_object(
            Bucket=self.bucket, Key=key, VersionId=version_id
        )["Body"].read()
        assert after == before, "legal-held version body changed"
        assert get_legal_hold(self.client, self.bucket, key, version_id) == "ON"
        skip_unsupported_version_target(status, text)
        assert status in (403, 409), response_summary(status, text)
        return f"HTTP {status}; held version unchanged"

    def retained_key_creates_new_version(self, mode: str) -> str:
        key, original_version = self.create_retained(
            f"{mode.lower()}-new-version", mode
        )
        before = snapshot(self.client, self.bucket, key, original_version)
        response = self.client.put_object(Bucket=self.bucket, Key=key, Body=b"new-version")
        new_version = require_version_id(response)
        self.assert_default_encryption(key, new_version)
        self.created.append((key, new_version))
        assert new_version != original_version
        assert snapshot(self.client, self.bucket, key, original_version) == before
        return "new version created; protected version unchanged"

    def retained_key_delete_marker(self, mode: str) -> str:
        key, version_id = self.create_retained(f"{mode.lower()}-delete-marker", mode)
        before = snapshot(self.client, self.bucket, key, version_id)
        response = self.client.delete_object(Bucket=self.bucket, Key=key)
        delete_marker_id = response.get("VersionId")
        assert response.get("DeleteMarker") is True
        assert delete_marker_id
        self.created.append((key, delete_marker_id))
        assert snapshot(self.client, self.bucket, key, version_id) == before
        return "delete marker created; protected version unchanged"

    def cleanup(self) -> list[tuple[str, str]]:
        remaining = []
        for key, version_id in reversed(self.created):
            try:
                self.client.put_object_legal_hold(
                    Bucket=self.bucket,
                    Key=key,
                    VersionId=version_id,
                    LegalHold={"Status": "OFF"},
                )
            except ClientError:
                pass
            try:
                self.client.delete_object(
                    Bucket=self.bucket,
                    Key=key,
                    VersionId=version_id,
                    BypassGovernanceRetention=True,
                )
            except ClientError:
                remaining.append((key, version_id))
        return remaining


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bucket",
        help="Existing Object Lock bucket; omitted or YOUR_LOCK_BUCKET auto-discovers one",
    )
    parser.add_argument("--credentials", default="credentials.json")
    parser.add_argument("--provider", default="e2")
    parser.add_argument(
        "--restricted-provider",
        help="Optional provider whose principal lacks s3:BypassGovernanceRetention",
    )
    parser.add_argument("--prefix", default="object-lock-matrix")
    parser.add_argument(
        "--retain-minutes",
        type=int,
        default=5,
        help="Base retention interval; some cases retain for up to 3x this value",
    )
    parser.add_argument(
        "--require-default-encryption",
        action="store_true",
        help="Require an existing bucket encryption rule and verify test versions are encrypted",
    )
    parser.add_argument(
        "--results-json",
        help="Write structured case outcomes to this JSON file",
    )
    args = parser.parse_args()
    if args.retain_minutes < 1:
        parser.error("--retain-minutes must be at least 1")
    return args


def load_credentials(path: str, provider: str) -> dict:
    document = json.loads(Path(path).read_text(encoding="utf-8"))
    try:
        credentials = document[provider]
    except KeyError as exc:
        raise SystemExit(f"Provider '{provider}' not found in {path}") from exc
    required = ("access_key", "secret_key", "region", "endpoint_url")
    missing = [name for name in required if not credentials.get(name)]
    if missing:
        raise SystemExit(f"Provider '{provider}' is missing: {', '.join(missing)}")
    return credentials


def make_client(credentials: dict):
    return boto3.client(
        "s3",
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
        region_name=credentials["region"],
        endpoint_url=credentials["endpoint_url"],
    )


def validate_bucket(
    client, bucket: str, require_default_encryption: bool = False
) -> None:
    try:
        versioning = client.get_bucket_versioning(Bucket=bucket).get("Status")
        configuration = client.get_object_lock_configuration(Bucket=bucket).get(
            "ObjectLockConfiguration", {}
        )
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", type(exc).__name__)
        message = exc.response.get("Error", {}).get("Message", str(exc))
        raise SystemExit(f"Cannot use bucket '{bucket}': {code}: {message}") from None
    if versioning != "Enabled":
        raise SystemExit(f"Bucket '{bucket}' must have versioning enabled")
    if configuration.get("ObjectLockEnabled") != "Enabled":
        raise SystemExit(f"Bucket '{bucket}' must have Object Lock enabled")
    if configuration.get("Rule"):
        raise SystemExit(
            f"Bucket '{bucket}' has default retention configured. Use a lock-enabled "
            "bucket without a default rule so legal-hold-only cases stay isolated."
        )
    if require_default_encryption:
        try:
            encryption = client.get_bucket_encryption(Bucket=bucket).get(
                "ServerSideEncryptionConfiguration", {}
            )
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", type(exc).__name__)
            raise SystemExit(
                f"Bucket '{bucket}' has no readable default encryption configuration: {code}"
            ) from None
        algorithms = [
            rule.get("ApplyServerSideEncryptionByDefault", {}).get("SSEAlgorithm")
            for rule in encryption.get("Rules", [])
        ]
        if not any(algorithms):
            raise SystemExit(
                f"Bucket '{bucket}' must have a default server-side encryption rule"
            )


def discover_bucket(client, require_default_encryption: bool = False) -> str:
    try:
        buckets = client.list_buckets().get("Buckets", [])
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", type(exc).__name__)
        raise SystemExit(f"Could not list buckets for auto-discovery: {code}") from None
    for item in buckets:
        bucket = item["Name"]
        try:
            validate_bucket(client, bucket, require_default_encryption)
            return bucket
        except SystemExit:
            continue
    raise SystemExit(
        "No eligible bucket found. Create or specify a bucket with Object Lock and "
        "versioning enabled and no default retention rule."
    )


def require_version_id(response: dict) -> str:
    version_id = response.get("VersionId")
    if not version_id:
        raise AssertionError("PUT succeeded without returning VersionId")
    return version_id


def get_retention(client, bucket: str, key: str, version_id: str) -> dict:
    return client.get_object_retention(
        Bucket=bucket, Key=key, VersionId=version_id
    ).get("Retention", {})


def get_legal_hold(client, bucket: str, key: str, version_id: str) -> str | None:
    return client.get_object_legal_hold(
        Bucket=bucket, Key=key, VersionId=version_id
    ).get("LegalHold", {}).get("Status")


def snapshot(client, bucket: str, key: str, version_id: str) -> dict:
    response = client.get_object(Bucket=bucket, Key=key, VersionId=version_id)
    retention = get_retention(client, bucket, key, version_id)
    return {
        "body": response["Body"].read(),
        "etag": response.get("ETag"),
        "mode": retention.get("Mode"),
        "retain_until": retention.get("RetainUntilDate"),
    }


def same_instant(actual: datetime | None, expected: datetime) -> bool:
    return actual is not None and abs((actual - expected).total_seconds()) < 1


def version_exists(client, bucket: str, key: str, version_id: str) -> bool:
    try:
        client.head_object(Bucket=bucket, Key=key, VersionId=version_id)
        return True
    except ClientError as exc:
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = exc.response.get("Error", {}).get("Code")
        if status == 404 or code in ("NoSuchKey", "NoSuchVersion"):
            return False
        raise


def raw_version_put(
    credentials: dict,
    bucket: str,
    key: str,
    version_id: str,
    body: bytes,
    mode: str,
    retain_until: datetime,
    bypass: bool,
) -> tuple[int, str]:
    endpoint = credentials["endpoint_url"].rstrip("/")
    url = (
        f"{endpoint}/{quote(bucket)}/{quote(key, safe='/~')}"
        f"?versionId={quote(version_id)}"
    )
    headers = {
        "content-type": "application/octet-stream",
        "x-amz-object-lock-mode": mode,
        "x-amz-object-lock-retain-until-date": retain_until.isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z"),
    }
    if bypass:
        headers["x-amz-bypass-governance-retention"] = "true"
    request = AWSRequest(method="PUT", url=url, data=body, headers=headers)
    session = boto3.Session(
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
    )
    S3SigV4Auth(session.get_credentials(), "s3", credentials["region"]).add_auth(
        request
    )
    response = URLLib3Session().send(request.prepare())
    return response.status_code, response.content.decode("utf-8", errors="replace")


def response_summary(status: int, text: str) -> str:
    code_match = re.search(r"<Code>(.+?)</Code>", text)
    message_match = re.search(r"<Message>(.+?)</Message>", text)
    code = code_match.group(1) if code_match else "no error code"
    message = message_match.group(1) if message_match else "no error message"
    return f"unexpected HTTP {status} ({code}: {message})"


def is_unsupported_version_target(status: int, text: str) -> bool:
    return status == 400 and (
        "destination version ID may only be supplied by replication requests" in text
    )


def skip_unsupported_version_target(status: int, text: str) -> None:
    if is_unsupported_version_target(status, text):
        raise SkipCase(
            "endpoint rejects destination versionId outside replication requests; "
            "target version remained unchanged"
        )


def run_restricted_iam_cases(
    matrix: ObjectLockMatrix, restricted_credentials: dict
) -> None:
    restricted = make_client(restricted_credentials)

    def retention_case() -> str:
        key, version_id = matrix.create_retained("iam-no-bypass-retention")
        matrix.expect_protected(
            lambda: restricted.put_object_retention(
                Bucket=matrix.bucket,
                Key=key,
                VersionId=version_id,
                Retention={
                    "Mode": "GOVERNANCE",
                    "RetainUntilDate": matrix.retain_at(),
                },
                BypassGovernanceRetention=True,
            ),
            "restricted principal retention bypass",
        )
        return "bypass header rejected without IAM permission"

    def delete_case() -> str:
        key, version_id = matrix.create_retained("iam-no-bypass-delete")
        matrix.expect_protected(
            lambda: restricted.delete_object(
                Bucket=matrix.bucket,
                Key=key,
                VersionId=version_id,
                BypassGovernanceRetention=True,
            ),
            "restricted principal delete bypass",
        )
        return "delete bypass rejected without IAM permission"

    matrix.run_case("IAM: bypass retention without permission", retention_case)
    matrix.run_case("IAM: bypass delete without permission", delete_case)


def print_results(results: list[Result]) -> None:
    print("\nOBJECT LOCK MATRIX")
    print("=" * 100)
    for result in results:
        print(f"{result.status:<5} {result.name:<55} {result.detail}")
    print("=" * 100)
    counts = {
        status: sum(result.status == status for result in results)
        for status in ("PASS", "FAIL", "SKIP")
    }
    print(
        f"PASS={counts['PASS']} FAIL={counts['FAIL']} SKIP={counts['SKIP']} "
        f"TOTAL={len(results)}"
    )


def main() -> None:
    args = parse_args()
    credentials = load_credentials(args.credentials, args.provider)
    client = make_client(credentials)
    requested_bucket = args.bucket
    if not requested_bucket or requested_bucket == "YOUR_LOCK_BUCKET":
        bucket = discover_bucket(client, args.require_default_encryption)
        print(f"Auto-discovered Object Lock bucket: {bucket}")
    else:
        bucket = requested_bucket
        validate_bucket(client, bucket, args.require_default_encryption)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    matrix = ObjectLockMatrix(
        credentials,
        bucket,
        f"{args.prefix}/{run_id}",
        args.retain_minutes,
        require_default_encryption=args.require_default_encryption,
    )

    matrix.run_case("GOVERNANCE: extend without bypass", matrix.governance_extend)
    matrix.run_case(
        "GOVERNANCE: shorten without bypass",
        matrix.governance_shorten_without_bypass,
    )
    matrix.run_case(
        "GOVERNANCE: shorten with bypass", matrix.governance_shorten_with_bypass
    )
    matrix.run_case(
        "GOVERNANCE: delete version without bypass",
        matrix.governance_delete_without_bypass,
    )
    matrix.run_case(
        "GOVERNANCE: delete version with bypass",
        matrix.governance_delete_with_bypass,
    )
    matrix.run_case(
        "GOVERNANCE: raw targeted PUT without bypass",
        matrix.governance_raw_overwrite_without_bypass,
    )
    matrix.run_case(
        "GOVERNANCE: raw targeted PUT with bypass",
        matrix.governance_raw_overwrite_with_bypass,
    )
    matrix.run_case(
        "GOVERNANCE: strengthen mode to COMPLIANCE",
        matrix.governance_upgrade_to_compliance,
    )

    matrix.run_case("COMPLIANCE: extend", matrix.compliance_extend)
    matrix.run_case(
        "COMPLIANCE: shorten without bypass", lambda: matrix.compliance_shorten(False)
    )
    matrix.run_case(
        "COMPLIANCE: shorten with bypass", lambda: matrix.compliance_shorten(True)
    )
    matrix.run_case("COMPLIANCE: downgrade mode", matrix.compliance_downgrade)
    matrix.run_case(
        "COMPLIANCE: delete version without bypass",
        lambda: matrix.compliance_delete(False),
    )
    matrix.run_case(
        "COMPLIANCE: delete version with bypass",
        lambda: matrix.compliance_delete(True),
    )
    matrix.run_case(
        "COMPLIANCE: raw targeted PUT without bypass",
        lambda: matrix.compliance_raw_overwrite(False),
    )
    matrix.run_case(
        "COMPLIANCE: raw targeted PUT with bypass",
        lambda: matrix.compliance_raw_overwrite(True),
    )

    matrix.run_case(
        "LEGAL HOLD: delete without bypass", lambda: matrix.legal_hold_delete(False)
    )
    matrix.run_case(
        "LEGAL HOLD: delete with governance bypass",
        lambda: matrix.legal_hold_delete(True),
    )
    matrix.run_case(
        "LEGAL HOLD: release then delete", matrix.legal_hold_release_then_delete
    )
    matrix.run_case(
        "LEGAL HOLD + GOVERNANCE: independent enforcement",
        matrix.legal_hold_and_governance,
    )
    matrix.run_case(
        "LEGAL HOLD + COMPLIANCE: independent enforcement",
        matrix.legal_hold_and_compliance,
    )
    matrix.run_case(
        "LEGAL HOLD: raw targeted PUT without bypass",
        lambda: matrix.legal_hold_raw_overwrite(False),
    )
    matrix.run_case(
        "LEGAL HOLD: raw targeted PUT with governance bypass",
        lambda: matrix.legal_hold_raw_overwrite(True),
    )

    for mode in ("GOVERNANCE", "COMPLIANCE"):
        matrix.run_case(
            f"{mode}: ordinary PUT creates a new version",
            lambda mode=mode: matrix.retained_key_creates_new_version(mode),
        )
        matrix.run_case(
            f"{mode}: unversioned DELETE creates delete marker",
            lambda mode=mode: matrix.retained_key_delete_marker(mode),
        )

    if args.restricted_provider:
        restricted_credentials = load_credentials(
            args.credentials, args.restricted_provider
        )
        run_restricted_iam_cases(matrix, restricted_credentials)
    else:
        matrix.skip(
            "IAM: bypass denied without s3:BypassGovernanceRetention",
            "provide --restricted-provider to run",
        )

    remaining = matrix.cleanup()
    print_results(matrix.results)
    if args.results_json:
        results_path = Path(args.results_json)
        results_path.parent.mkdir(parents=True, exist_ok=True)
        results_path.write_text(
            json.dumps({
                "cases": [asdict(result) for result in matrix.results],
                "remaining_protected_versions": [
                    {"key": key, "version_id": version_id}
                    for key, version_id in remaining
                ],
            }, indent=2, default=str),
            encoding="utf-8",
        )
    if remaining:
        print(
            f"\nCleanup left {len(remaining)} protected version(s), normally COMPLIANCE "
            "versions. They can be deleted after retention expires:"
        )
        for key, version_id in remaining:
            print(f"  {key}  versionId={version_id}")
    if any(result.status == "FAIL" for result in matrix.results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
