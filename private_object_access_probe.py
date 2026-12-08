#!/usr/bin/env python3
"""Verify anonymous and presigned access to a private S3 object."""

import argparse
import hashlib
import json
import secrets
import time
from dataclasses import dataclass
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener, urlopen

import boto3


@dataclass
class HttpResult:
    status: int
    final_url: str
    location: str | None
    body: bytes


class NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Create a private test object, probe anonymous HEAD/GET behavior, "
            "and verify an expiring presigned GET URL."
        )
    )
    parser.add_argument("--bucket", required=True, help="Existing bucket to test")
    parser.add_argument("--provider", default="e2", help="Key in credentials.json")
    parser.add_argument("--credentials", default="credentials.json")
    parser.add_argument(
        "--expires-in",
        type=int,
        default=5,
        help="Presigned URL lifetime in seconds (default: 5)",
    )
    parser.add_argument(
        "--skip-expiry-check",
        action="store_true",
        help="Do not wait for and verify URL expiration",
    )
    return parser.parse_args()


def load_provider(path: str, provider: str) -> dict:
    providers = json.loads(Path(path).read_text(encoding="utf-8"))
    try:
        return providers[provider]
    except KeyError as exc:
        raise SystemExit(f"Provider '{provider}' not found in {path}") from exc


def request(url: str, method: str, follow_redirects: bool) -> HttpResult:
    req = Request(url, method=method, headers={"User-Agent": "private-access-probe/1.0"})
    opener = None if follow_redirects else build_opener(NoRedirectHandler())

    try:
        response = urlopen(req, timeout=30) if opener is None else opener.open(req, timeout=30)
        with response:
            body = response.read() if method == "GET" else b""
            return HttpResult(
                status=response.status,
                final_url=response.geturl(),
                location=response.headers.get("Location"),
                body=body,
            )
    except HTTPError as exc:
        body = exc.read() if method == "GET" else b""
        return HttpResult(
            status=exc.code,
            final_url=exc.geturl(),
            location=exc.headers.get("Location"),
            body=body,
        )
    except URLError as exc:
        raise RuntimeError(f"{method} request failed: {exc.reason}") from exc


def safe_url(url: str) -> str:
    parts = urlsplit(url)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))


def print_result(label: str, result: HttpResult, marker: bytes) -> None:
    disclosed = result.body == marker
    suffix = f", object_disclosed={disclosed}" if result.body else ""
    print(f"  {label:<20} HTTP {result.status}{suffix}")
    if result.location:
        print(f"    Location: {safe_url(result.location)}")
    if result.final_url != result.location:
        print(f"    Final URL: {safe_url(result.final_url)}")


def main() -> int:
    args = parse_args()
    if args.expires_in < 1:
        raise SystemExit("--expires-in must be at least 1 second")

    config = load_provider(args.credentials, args.provider)
    client = boto3.client(
        "s3",
        aws_access_key_id=config["access_key"],
        aws_secret_access_key=config["secret_key"],
        region_name=config["region"],
        endpoint_url=config["endpoint_url"],
    )

    nonce = secrets.token_hex(16)
    key = f"private-access-probe/{nonce}.txt"
    marker = f"private-probe-{nonce}".encode("ascii")
    marker_hash = hashlib.sha256(marker).hexdigest()
    version_id = None

    print(f"Provider: {args.provider}")
    print(f"Bucket:   {args.bucket}")
    print(f"Key:      {key}")
    print(f"Marker:   SHA-256 {marker_hash}")

    try:
        put_response = client.put_object(Bucket=args.bucket, Key=key, Body=marker)
        version_id = put_response.get("VersionId")

        presigned_url = client.generate_presigned_url(
            "get_object",
            Params={"Bucket": args.bucket, "Key": key},
            ExpiresIn=args.expires_in,
        )
        anonymous_url = safe_url(presigned_url)

        signed = request(presigned_url, "GET", follow_redirects=True)
        if signed.status != 200 or signed.body != marker:
            print("FAIL: signed baseline did not return the test object")
            return 2
        print("Signed baseline: PASS")

        print("\nAnonymous probes:")
        head_initial = request(anonymous_url, "HEAD", follow_redirects=False)
        get_initial = request(anonymous_url, "GET", follow_redirects=False)
        head_final = request(anonymous_url, "HEAD", follow_redirects=True)
        get_final = request(anonymous_url, "GET", follow_redirects=True)
        print_result("HEAD, no redirects", head_initial, marker)
        print_result("GET, no redirects", get_initial, marker)
        print_result("HEAD, redirects", head_final, marker)
        print_result("GET, redirects", get_final, marker)

        anonymous_denied = get_initial.body != marker and get_final.body != marker
        print(
            "Anonymous access: "
            + ("PASS (object bytes were not returned)" if anonymous_denied else "FAIL (object disclosed)")
        )

        print("\nPresigned GET:")
        print(f"  Before expiration: PASS (HTTP {signed.status}, object matched)")
        expiry_denied = True
        if args.skip_expiry_check:
            print("  After expiration:  SKIPPED")
        else:
            wait_seconds = args.expires_in + 2
            print(f"  Waiting {wait_seconds} seconds for expiration...")
            time.sleep(wait_seconds)
            expired = request(presigned_url, "GET", follow_redirects=True)
            expiry_denied = expired.status >= 400 and expired.body != marker
            verdict = "PASS" if expiry_denied else "FAIL"
            print(f"  After expiration:  {verdict} (HTTP {expired.status})")

        if anonymous_denied and expiry_denied:
            print("\nOVERALL: PASS")
            return 0

        print("\nOVERALL: FAIL")
        return 1
    finally:
        delete_args = {"Bucket": args.bucket, "Key": key}
        if version_id:
            delete_args["VersionId"] = version_id
        try:
            client.delete_object(**delete_args)
            print("Cleanup: test object removed")
        except Exception as exc:
            print(f"Cleanup warning: {exc}")


if __name__ == "__main__":
    raise SystemExit(main())