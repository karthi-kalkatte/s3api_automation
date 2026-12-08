"""Compare GOVERNANCE retention enforcement: bypass vs no-bypass, across providers.

Runs four targeted-PUT probes and prints a result table. Each probe creates its
own fresh v1/v2 pair so runs are fully independent.
"""

import argparse
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

import boto3
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.exceptions import ClientError
from botocore.httpsession import URLLib3Session


# ── CLI ───────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Test GOVERNANCE bypass enforcement across providers"
    )
    parser.add_argument("--credentials", default="credentials.json")
    parser.add_argument(
        "--providers",
        nargs="+",
        default=["e2", "aws"],
        metavar="PROVIDER",
        help="Providers to test (must exist in credentials file)",
    )
    parser.add_argument(
        "--bucket-map",
        nargs="+",
        metavar="PROVIDER=BUCKET",
        help="Override bucket per provider, e.g. e2=retention aws=karthik-objectlock",
    )
    parser.add_argument(
        "--key-prefix",
        default="bypass-cmp",
        help="Key prefix; a unique suffix is appended per probe",
    )
    parser.add_argument(
        "--retain-days",
        type=int,
        default=3,
        help="Retention days applied to v1/v2 during setup",
    )
    return parser.parse_args()


# ── helpers ───────────────────────────────────────────────────────────────────

def load_provider(credentials_file: str, provider: str) -> dict:
    path = Path(credentials_file)
    try:
        return json.loads(path.read_text())[provider]
    except KeyError:
        raise SystemExit(f"Provider '{provider}' not found in {credentials_file}")


def make_client(creds: dict):
    return boto3.client(
        "s3",
        aws_access_key_id=creds["access_key"],
        aws_secret_access_key=creds["secret_key"],
        region_name=creds["region"],
        endpoint_url=creds["endpoint_url"],
    )


def find_lock_bucket(client) -> str | None:
    for item in client.list_buckets().get("Buckets", []):
        bucket = item["Name"]
        try:
            client.get_object_lock_configuration(Bucket=bucket)
            if client.get_bucket_versioning(Bucket=bucket).get("Status") == "Enabled":
                return bucket
        except ClientError:
            pass
    return None


def put_retained_versions(client, bucket: str, key: str, retain_until: datetime) -> tuple[str, str]:
    ids = []
    for body in (b"v1", b"v2"):
        r = client.put_object(
            Bucket=bucket, Key=key, Body=body,
            ObjectLockMode="GOVERNANCE",
            ObjectLockRetainUntilDate=retain_until,
        )
        vid = r.get("VersionId")
        if not vid:
            raise RuntimeError("Server did not return a VersionId")
        ids.append(vid)
    return ids[0], ids[1]


def read_version(client, bucket: str, key: str, vid: str) -> dict:
    r = client.get_object(Bucket=bucket, Key=key, VersionId=vid)
    body = r["Body"].read()
    try:
        ret = client.get_object_retention(Bucket=bucket, Key=key, VersionId=vid).get("Retention")
    except ClientError:
        ret = None
    return {"etag": r.get("ETag"), "body": body, "retention": ret}


def raw_put(creds: dict, bucket: str, key: str, vid: str,
            body: bytes, retain_until: str, bypass: bool) -> tuple[int, str]:
    endpoint = creds["endpoint_url"].rstrip("/")
    url = f"{endpoint}/{quote(bucket)}/{quote(key, safe='/~')}?versionId={quote(vid)}"
    headers = {
        "content-type": "application/octet-stream",
        "x-amz-object-lock-mode": "GOVERNANCE",
        "x-amz-object-lock-retain-until-date": retain_until,
    }
    if bypass:
        headers["x-amz-bypass-governance-retention"] = "true"
    req = AWSRequest(method="PUT", url=url, data=body, headers=headers)
    bsession = boto3.Session(
        aws_access_key_id=creds["access_key"],
        aws_secret_access_key=creds["secret_key"],
    )
    S3SigV4Auth(bsession.get_credentials(), "s3", creds["region"]).add_auth(req)
    resp = URLLib3Session().send(req.prepare())
    return resp.status_code, resp.content.decode("utf-8", errors="replace")


def cleanup(client, bucket: str, key: str, *version_ids: str):
    for vid in version_ids:
        try:
            client.put_object_retention(
                Bucket=bucket, Key=key, VersionId=vid,
                Retention={"Mode": "GOVERNANCE", "RetainUntilDate": datetime.now(timezone.utc)},
                BypassGovernanceRetention=True,
            )
        except Exception:
            pass
        try:
            client.delete_object(Bucket=bucket, Key=key, VersionId=vid,
                                 BypassGovernanceRetention=True)
        except Exception:
            pass


# ── probe ─────────────────────────────────────────────────────────────────────

@dataclass
class ProbeResult:
    provider: str
    bypass: bool
    http_status: int
    version_changed: bool
    error_code: str


def probe(creds: dict, client, bucket: str, key: str,
          retain_days: int, bypass: bool, provider: str) -> ProbeResult:
    retain_until_dt = datetime.now(timezone.utc) + timedelta(days=retain_days)
    short_retain = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime(
        "%Y-%m-%dT%H:%M:%S.000Z"
    )
    v1, v2 = put_retained_versions(client, bucket, key, retain_until_dt)
    before = read_version(client, bucket, key, v1)

    status, text = raw_put(creds, bucket, key, v1, b"overwrite-attempt", short_retain, bypass)

    after = read_version(client, bucket, key, v1)
    changed = before != after

    # extract error code if present
    import re
    m = re.search(r"<Code>(.+?)</Code>", text)
    error_code = m.group(1) if m else ""

    cleanup(client, bucket, key, v1, v2)
    return ProbeResult(
        provider=provider,
        bypass=bypass,
        http_status=status,
        version_changed=changed,
        error_code=error_code,
    )


# ── main ─────────────────────────────────────────────────────────────────────

def main() -> None:
    args = parse_args()

    bucket_map: dict[str, str] = {}
    for entry in (args.bucket_map or []):
        p, _, b = entry.partition("=")
        bucket_map[p] = b

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    results: list[ProbeResult] = []

    for provider in args.providers:
        creds = load_provider(args.credentials, provider)
        client = make_client(creds)

        bucket = bucket_map.get(provider) or find_lock_bucket(client)
        if not bucket:
            print(f"[{provider}] No Object Lock + versioning bucket found — skipped")
            continue

        print(f"[{provider}] using bucket '{bucket}'")
        for bypass in (False, True):
            label = "bypass" if bypass else "no-bypass"
            key = f"{args.key_prefix}/{timestamp}-{provider}-{label}.txt"
            print(f"  probing {label} ...", end=" ", flush=True)
            try:
                r = probe(creds, client, bucket, key, args.retain_days, bypass, provider)
                results.append(r)
                print(f"HTTP {r.http_status}  changed={r.version_changed}")
            except Exception as exc:
                print(f"ERROR: {exc}")

    # ── summary table ─────────────────────────────────────────────────────────
    col = [20, 12, 7, 15, 30]
    hdr = ["Provider", "Bypass", "HTTP", "Version changed", "Error code / verdict"]
    sep = "  ".join("-" * w for w in col)
    fmt = "  ".join(f"{{:<{w}}}" for w in col)

    print("\n" + "=" * sum(col))
    print(fmt.format(*hdr))
    print(sep)
    for r in results:
        bypass_str = "yes" if r.bypass else "no"
        if r.version_changed:
            verdict = "BUG — retention bypassed"
        elif r.http_status in (403, 409) or (r.http_status == 400 and (
                "WORM" in r.error_code or "protected" in r.error_code.lower())):
            verdict = "PASS — correctly rejected"
        elif r.http_status == 400:
            verdict = f"PASS — {r.error_code}"
        elif r.bypass and r.http_status == 200:
            verdict = "PASS — bypass succeeded"
        else:
            verdict = r.error_code or str(r.http_status)
        print(fmt.format(r.provider, bypass_str, str(r.http_status), str(r.version_changed), verdict))
    print("=" * sum(col))


if __name__ == "__main__":
    main()
