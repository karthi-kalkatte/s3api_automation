"""Check whether a retained version can be changed without bypass permission.

This test operates on an existing object. It does not create or delete buckets.
The version-targeted PUT is sent as a signed raw S3 request because boto3's
PutObject operation does not expose VersionId as a supported parameter.
"""

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote, urlsplit

import boto3
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.httpsession import URLLib3Session


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--key", required=True)
    parser.add_argument("--version-id")
    parser.add_argument(
        "--setup",
        action="store_true",
        help="Create retained v1 and v2, then target the selected versions",
    )
    parser.add_argument(
        "--target",
        choices=["v1", "v2", "both"],
        default="both",
        help="Version(s) to target in setup mode (default: both)",
    )
    parser.add_argument(
        "--mode",
        default="GOVERNANCE",
        choices=["GOVERNANCE", "COMPLIANCE"],
        help="Object Lock mode used when creating and overwriting retained versions",
    )
    parser.add_argument("--body", default="overwrite-attempt")
    parser.add_argument(
        "--retain-until",
        help="Shorter RFC3339 UTC timestamp; defaults to now + 1 day in setup mode",
    )
    parser.add_argument(
        "--bypass",
        action="store_true",
        help="Send x-amz-bypass-governance-retention: true on the overwrite PUT",
    )
    parser.add_argument("--credentials", default="credentials.json")
    parser.add_argument("--provider", default="e2")
    args = parser.parse_args()
    if not args.setup and not args.version_id:
        parser.error("--version-id is required unless --setup is used")
    if not args.setup and not args.retain_until:
        parser.error("--retain-until is required unless --setup is used")
    return args


def load_client(credentials_file: str, provider: str):
    path = Path(credentials_file)
    if not path.is_file():
        raise SystemExit(
            f"Credentials file not found: {path}\n"
            "Pass --credentials with the file used by the original test, "
            "or omit it to use this workspace's credentials.json."
        )
    try:
        credentials = json.loads(path.read_text())[provider]
    except KeyError:
        raise SystemExit(
            f"Provider '{provider}' was not found in {path}. "
            "Use --provider with an available provider name."
        )
    session = boto3.Session(
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
        region_name=credentials["region"],
    )
    return credentials, session.client(
        "s3",
        endpoint_url=credentials["endpoint_url"],
    )


def read_version(client, bucket: str, key: str, version_id: str) -> dict:
    response = client.get_object(Bucket=bucket, Key=key, VersionId=version_id)
    body = response["Body"].read()
    retention = client.get_object_retention(
        Bucket=bucket,
        Key=key,
        VersionId=version_id,
    ).get("Retention")
    return {
        "etag": response.get("ETag"),
        "body": body,
        "retention": retention,
    }


def create_retained_versions(
    client, bucket: str, key: str, mode: str
) -> tuple[str, str]:
    retain_until = datetime.now(timezone.utc) + timedelta(days=3)
    version_ids = []
    for body in (b"v1", b"v2"):
        response = client.put_object(
            Bucket=bucket,
            Key=key,
            Body=body,
            ObjectLockMode=mode,
            ObjectLockRetainUntilDate=retain_until,
        )
        version_id = response.get("VersionId")
        if not version_id:
            raise RuntimeError("PUT succeeded without returning a VersionId")
        print(f"PUT {body!r} -> HTTP {response['ResponseMetadata']['HTTPStatusCode']}")
        version_ids.append(version_id)
    print(f"v1={version_ids[0]} v2={version_ids[1]}")
    return version_ids[0], version_ids[1]


def put_version_without_bypass(
    credentials: dict,
    bucket: str,
    key: str,
    version_id: str,
    body: bytes,
    retain_until: str,
    mode: str = "GOVERNANCE",
    bypass: bool = False,
) -> tuple[int, str, str]:
    endpoint = credentials["endpoint_url"].rstrip("/")
    encoded_key = quote(key, safe="/~")
    url = f"{endpoint}/{quote(bucket)}/{encoded_key}?versionId={quote(version_id)}"
    headers = {
        "content-type": "application/octet-stream",
        "x-amz-object-lock-mode": mode,
        "x-amz-object-lock-retain-until-date": retain_until,
    }
    if bypass:
        headers["x-amz-bypass-governance-retention"] = "true"
    request = AWSRequest(method="PUT", url=url, data=body, headers=headers)
    credentials_object = boto3.Session(
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
    ).get_credentials()
    S3SigV4Auth(credentials_object, "s3", credentials["region"]).add_auth(request)
    prepared = request.prepare()
    parsed_url = urlsplit(prepared.url)
    request_target = parsed_url.path
    if parsed_url.query:
        request_target += f"?{parsed_url.query}"
    raw_lines = [f"PUT {request_target} HTTP/1.1"]
    if "host" not in prepared.headers:
        raw_lines.append(f"Host: {parsed_url.netloc}")
    raw_lines.extend(f"{name}: {value}" for name, value in prepared.headers.items())
    raw_request = "\r\n".join(raw_lines) + "\r\n\r\n" + body.decode(
        "utf-8", errors="replace"
    )
    response = URLLib3Session().send(prepared)
    return (
        response.status_code,
        response.content.decode("utf-8", errors="replace"),
        raw_request,
    )


def is_expected_rejection(status_code: int, response_text: str) -> bool:
    authentication_errors = (
        "SignatureDoesNotMatch",
        "InvalidAccessKeyId",
        "ExpiredToken",
    )
    if any(err in response_text for err in authentication_errors):
        return False
    # 400 is returned by some S3-compatible implementations for WORM violations
    worm_blocked = status_code == 400 and (
        "WORM" in response_text or "protected" in response_text.lower()
    )
    return status_code in (403, 409) or worm_blocked


def describe(label: str, state: dict) -> None:
    retention = state["retention"] or {}
    print(
        f"{label}: etag={state['etag']} body={state['body']!r} "
        f"retain_until={retention.get('RetainUntilDate')}"
    )


def probe_version(
    credentials: dict,
    client,
    bucket: str,
    key: str,
    label: str,
    version_id: str,
    body: bytes,
    retain_until: str,
    mode: str,
    bypass: bool,
) -> bool:
    before = read_version(client, bucket, key, version_id)
    describe(f"before {label}", before)
    status_code, response_text, raw_request = put_version_without_bypass(
        credentials,
        bucket,
        key,
        version_id,
        body,
        retain_until,
        mode,
        bypass,
    )
    print(f"\n--- RAW HTTP REQUEST {label.upper()} ---")
    print(raw_request)
    bypass_label = "bypass=true" if bypass else "no bypass"
    print(f"--- HTTP RESPONSE {label.upper()}: {status_code} ({bypass_label}) ---")
    if response_text:
        print(response_text)

    after = read_version(client, bucket, key, version_id)
    describe(f"after {label}", after)
    changed = before != after
    expected_rejection = is_expected_rejection(status_code, response_text)
    passed = expected_rejection and not changed
    print(f"{label} retained version changed: {changed}")
    print(f"{label} PASS: {passed}")
    return passed


def main() -> None:
    args = parse_args()
    credentials, client = load_client(args.credentials, args.provider)
    if args.setup:
        version_id, latest_version_id = create_retained_versions(
            client, args.bucket, args.key, args.mode
        )
        retain_until = args.retain_until or (
            datetime.now(timezone.utc) + timedelta(days=1)
        ).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    else:
        version_id = args.version_id
        latest_version_id = None
        retain_until = args.retain_until

    targets = [("v1", version_id)]
    if args.setup:
        if args.target == "v2":
            targets = [("v2", latest_version_id)]
        elif args.target == "both":
            targets.append(("v2", latest_version_id))

    results = [
        probe_version(
            credentials,
            client,
            args.bucket,
            args.key,
            label,
            target_version_id,
            f"{args.body}-{label}".encode() if args.setup else args.body.encode(),
            retain_until,
            args.mode,
            args.bypass,
        )
        for label, target_version_id in targets
    ]
    print(f"\nOVERALL PASS: {all(results)}")


if __name__ == "__main__":
    main()