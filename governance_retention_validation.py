"""
Governance Retention Validation Tests
Validates the following IDrive e2 / S3-compatible behavior scenarios:

Scenario 1: PUT ?retention can INCREASE retention in GOVERNANCE mode (should succeed)
Scenario 2: PUT ?retention to DECREASE retention in GOVERNANCE mode (should fail: WORM protected)
Scenario 3: PUT ?retention with x-amz-bypass-governance-retention: true to DECREASE (should succeed if permission exists)
Scenario 4: Regular PUT with x-amz-object-lock-retain-until-date header set to SHORTER period
            - Does it succeed? What versionId is assigned?
Scenario 5: Regular PUT (no bypass) overwrites existing versionId — does e2 reuse the same versionId?
Scenario 6: Bucket policy to DENY PUT on objects that already have retention (immutability guard)
"""

import json
import os
import sys
import tempfile
import boto3
import botocore
from botocore.exceptions import ClientError
from datetime import datetime, timezone, timedelta


# ── credentials ──────────────────────────────────────────────────────────────

CREDS_FILE = os.path.join(os.path.dirname(__file__), "credentials.json")
with open(CREDS_FILE) as f:
    _creds = json.load(f)["e2"]

SESSION = boto3.Session(
    aws_access_key_id=_creds["access_key"],
    aws_secret_access_key=_creds["secret_key"],
    region_name=_creds["region"],
)
S3 = SESSION.client("s3", endpoint_url=_creds["endpoint_url"])

REGION = _creds["region"]
ENDPOINT = _creds["endpoint_url"]

# ── helpers ───────────────────────────────────────────────────────────────────

PASS = "\033[92mPASS\033[0m"
FAIL = "\033[91mFAIL\033[0m"
INFO = "\033[94mINFO\033[0m"
WARN = "\033[93mWARN\033[0m"

results: list[dict] = []


def log(label: str, status: str, detail: str = ""):
    tag = PASS if status == "PASS" else (FAIL if status == "FAIL" else INFO)
    print(f"  [{tag}] {label}")
    if detail:
        for line in detail.strip().splitlines():
            print(f"         {line}")
    results.append({"label": label, "status": status, "detail": detail})


def make_bucket(name: str):
    try:
        if REGION == "us-east-1":
            S3.create_bucket(Bucket=name, ObjectLockEnabledForBucket=True)
        else:
            S3.create_bucket(
                Bucket=name,
                CreateBucketConfiguration={"LocationConstraint": REGION},
                ObjectLockEnabledForBucket=True,
            )
        print(f"  [{INFO}] Bucket created: {name}")
    except ClientError as e:
        print(f"  [{WARN}] Bucket creation: {e}")


def put_object_get_version(bucket: str, key: str, body: bytes, **extra) -> str | None:
    """Upload object, return versionId."""
    try:
        r = S3.put_object(Bucket=bucket, Key=key, Body=body, **extra)
        return r.get("VersionId")
    except ClientError as e:
        print(f"  [{WARN}] put_object failed: {e}")
        return None


def get_current_retention(bucket: str, key: str, version_id: str) -> dict | None:
    try:
        r = S3.get_object_retention(Bucket=bucket, Key=key, VersionId=version_id)
        return r["Retention"]
    except ClientError as e:
        print(f"  [{WARN}] get_object_retention: {e}")
        return None


def future(days: int) -> datetime:
    return datetime.now(timezone.utc) + timedelta(days=days)


def cleanup_object(bucket: str, key: str, version_id: str):
    """Attempt to remove retention then delete — best-effort for test cleanup."""
    try:
        S3.put_object_retention(
            Bucket=bucket, Key=key, VersionId=version_id,
            Retention={"Mode": "GOVERNANCE", "RetainUntilDate": datetime.now(timezone.utc)},
            BypassGovernanceRetention=True,
        )
    except Exception:
        pass
    try:
        S3.delete_object(Bucket=bucket, Key=key, VersionId=version_id,
                         BypassGovernanceRetention=True)
    except Exception:
        pass


def delete_bucket_safe(bucket: str):
    """Delete all versions then the bucket — best-effort."""
    try:
        paginator = S3.get_paginator("list_object_versions")
        for page in paginator.paginate(Bucket=bucket):
            for v in page.get("Versions", []) + page.get("DeleteMarkers", []):
                try:
                    S3.delete_object(
                        Bucket=bucket, Key=v["Key"], VersionId=v["VersionId"],
                        BypassGovernanceRetention=True,
                    )
                except Exception:
                    pass
        S3.delete_bucket(Bucket=bucket)
        print(f"  [{INFO}] Bucket deleted: {bucket}")
    except Exception as e:
        print(f"  [{WARN}] Could not fully clean up bucket {bucket}: {e}")


# ── test scenarios ────────────────────────────────────────────────────────────

def scenario_1_increase_retention(bucket: str, key: str = "lock-test.txt"):
    print("\n[Scenario 1] PUT ?retention — INCREASE retention in GOVERNANCE mode")
    vid = put_object_get_version(bucket, key, b"scenario-1-data")
    if not vid:
        log("Upload object", "FAIL", "Could not upload object")
        return None, None

    base_date = future(5)
    S3.put_object_retention(
        Bucket=bucket, Key=key, VersionId=vid,
        Retention={"Mode": "GOVERNANCE", "RetainUntilDate": base_date},
    )
    print(f"  [{INFO}] Initial retention set: {base_date.date()} (5 days) | versionId={vid}")

    longer_date = future(10)
    try:
        S3.put_object_retention(
            Bucket=bucket, Key=key, VersionId=vid,
            Retention={"Mode": "GOVERNANCE", "RetainUntilDate": longer_date},
        )
        log("Increase retention via PUT ?retention", "PASS",
            f"New retain-until: {longer_date.date()} (10 days)")
    except ClientError as e:
        log("Increase retention via PUT ?retention", "FAIL", str(e))

    return key, vid


def scenario_2_decrease_retention_no_bypass(bucket: str, key: str, vid: str):
    print("\n[Scenario 2] PUT ?retention — DECREASE retention WITHOUT bypass (should be blocked)")
    shorter_date = future(2)
    try:
        S3.put_object_retention(
            Bucket=bucket, Key=key, VersionId=vid,
            Retention={"Mode": "GOVERNANCE", "RetainUntilDate": shorter_date},
        )
        log("Decrease retention (no bypass) via PUT ?retention", "FAIL",
            "Expected WORM/AccessDenied error but request SUCCEEDED — retention not enforced!")
    except ClientError as e:
        err_code = e.response["Error"]["Code"]
        err_msg  = e.response["Error"]["Message"]
        if err_code in ("AccessDenied", "ObjectLockConfigurationNotAllowedError") or \
                "WORM" in err_msg or "protected" in err_msg.lower():
            log("Decrease retention (no bypass) via PUT ?retention", "PASS",
                f"Correctly blocked — {err_code}: {err_msg}")
        else:
            log("Decrease retention (no bypass) via PUT ?retention", "FAIL",
                f"Unexpected error — {err_code}: {err_msg}")


def scenario_3_decrease_retention_with_bypass(bucket: str, key: str, vid: str):
    print("\n[Scenario 3] PUT ?retention — DECREASE retention WITH x-amz-bypass-governance-retention")
    shorter_date = future(2)
    try:
        S3.put_object_retention(
            Bucket=bucket, Key=key, VersionId=vid,
            Retention={"Mode": "GOVERNANCE", "RetainUntilDate": shorter_date},
            BypassGovernanceRetention=True,
        )
        ret = get_current_retention(bucket, key, vid)
        log("Decrease retention WITH bypass via PUT ?retention", "PASS",
            f"Retention decreased — new retain-until: {ret['RetainUntilDate'].date() if ret else 'unknown'} (target: 2 days)")
    except ClientError as e:
        err_code = e.response["Error"]["Code"]
        err_msg  = e.response["Error"]["Message"]
        log("Decrease retention WITH bypass via PUT ?retention", "FAIL",
            f"Blocked even with bypass header — {err_code}: {err_msg}\n"
            "IDrive e2 may not support BypassGovernanceRetention for retention updates.")


def scenario_4_regular_put_with_lock_header(bucket: str):
    print("\n[Scenario 4] Regular PUT + x-amz-object-lock-retain-until-date header (shorter period)")
    key = "lock-put-header-test.txt"
    v1 = put_object_get_version(bucket, key, b"original-data",
                                ObjectLockMode="GOVERNANCE",
                                ObjectLockRetainUntilDate=future(10))
    if not v1:
        log("Upload object with 10-day retention", "FAIL")
        return

    ret1 = get_current_retention(bucket, key, v1)
    print(f"  [{INFO}] Version 1 versionId : {v1}")
    print(f"  [{INFO}] Version 1 retain-until: {ret1['RetainUntilDate'].date() if ret1 else 'N/A'} (10 days)")

    # Now PUT again with shorter retention — does it succeed? Same versionId?
    short_date = future(3)
    try:
        r2 = S3.put_object(Bucket=bucket, Key=key, Body=b"overwrite-data",
                           ObjectLockMode="GOVERNANCE",
                           ObjectLockRetainUntilDate=short_date)
        v2 = r2.get("VersionId")
        print(f"  [{INFO}] Version 2 versionId : {v2}")

        same_version = (v1 == v2)
        if same_version:
            log("Regular PUT with shorter retain-until: versionId reused?", "FAIL",
                f"versionId is IDENTICAL to v1 ({v1}).\n"
                "IDrive e2 is reusing the same versionId — this destroys the original protected version!")
        else:
            log("Regular PUT with shorter retain-until: new versionId created", "PASS",
                f"New versionId {v2} ≠ original {v1} — correct versioning behavior.")

        ret2 = get_current_retention(bucket, key, v2)
        print(f"  [{INFO}] Version 2 retain-until: {ret2['RetainUntilDate'].date() if ret2 else 'N/A'} (target: 3 days)")

        if v2 and v2 != v1:
            log("Shorter retention applied on new version via regular PUT", "PASS",
                f"Original v1 ({v1}) still exists with longer retention — data not overwritten.")
        else:
            log("Shorter retention applied on new version via regular PUT", "FAIL",
                "Same version was overwritten — original retained data is GONE.")

        # Verify original version still exists and has original retention
        try:
            ret_original = get_current_retention(bucket, key, v1)
            if ret_original:
                print(f"  [{INFO}] Original v1 retention still present: {ret_original['RetainUntilDate'].date()}")
            else:
                print(f"  [{WARN}] Original v1 retention NOT found — version may have been overwritten!")
        except Exception as e:
            print(f"  [{WARN}] Could not check original v1: {e}")

        # cleanup v2 only (v1 may be needed for reference)
        cleanup_object(bucket, key, v2)
        if v1 and v1 != v2:
            cleanup_object(bucket, key, v1)

    except ClientError as e:
        err_code = e.response["Error"]["Code"]
        err_msg  = e.response["Error"]["Message"]
        log("Regular PUT with shorter retain-until header", "FAIL",
            f"PUT was blocked — {err_code}: {err_msg}\n"
            "IDrive e2 prevents regular PUT on WORM-protected object (good behavior).")


def scenario_5_plain_put_overwrite_version(bucket: str):
    print("\n[Scenario 5] Plain PUT (no lock headers, no bypass) — does it overwrite a retained version?")
    key = "lock-plain-overwrite.txt"

    # Upload with retention
    v1 = put_object_get_version(bucket, key, b"protected-original",
                                ObjectLockMode="GOVERNANCE",
                                ObjectLockRetainUntilDate=future(7))
    if not v1:
        log("Upload protected object", "FAIL")
        return

    ret1 = get_current_retention(bucket, key, v1)
    print(f"  [{INFO}] Protected versionId : {v1}")
    print(f"  [{INFO}] Retention            : {ret1['RetainUntilDate'].date() if ret1 else 'N/A'} (7 days)")

    # Plain PUT without any lock headers
    try:
        r2 = S3.put_object(Bucket=bucket, Key=key, Body=b"new-overwrite-no-retention")
        v2 = r2.get("VersionId")
        print(f"  [{INFO}] Plain PUT versionId  : {v2}")

        same_version = (v1 == v2)
        if same_version:
            log("Plain PUT creates NEW versionId (not reusing old)", "FAIL",
                f"Same versionId {v1} — IDrive e2 REUSED the versionId.\n"
                "The original GOVERNANCE-retained version was OVERWRITTEN by a plain PUT!\n"
                "This is a critical immutability bypass — no bypass permission required.")
        else:
            log("Plain PUT creates NEW versionId (not reusing old)", "PASS",
                f"New versionId {v2} created — original v1 ({v1}) still retained separately.")

        # Check if v1 still has retention
        ret_check = get_current_retention(bucket, key, v1)
        if ret_check:
            log("Original v1 retention survives plain PUT of new version", "PASS",
                f"v1 retain-until still: {ret_check['RetainUntilDate'].date()}")
        else:
            log("Original v1 retention survives plain PUT of new version", "FAIL",
                f"v1 retention GONE after plain PUT — immutability is broken!")

        # Cleanup
        cleanup_object(bucket, key, v2 or v1)
        if v1 and v1 != v2:
            cleanup_object(bucket, key, v1)

    except ClientError as e:
        err_code = e.response["Error"]["Code"]
        err_msg  = e.response["Error"]["Message"]
        log("Plain PUT blocked on bucket with retained object", "PASS",
            f"PUT was blocked — {err_code}: {err_msg}\n"
            "IDrive e2 prevents plain PUT on retained bucket (strong immutability).")


def scenario_6_bucket_policy_deny_put_on_retained(bucket: str):
    print("\n[Scenario 6] Bucket policy — DENY s3:PutObject when object-lock retention is active")

    # Build a policy that denies PutObject unless the caller has bypass or if object already has retention
    # Condition: deny if s3:object-lock-remaining-retention-days is not null (object already retained)
    # Note: this condition key name varies by S3-compatible impl; we try standard AWS naming.
    key = "policy-guard-test.txt"
    account_arn = f"arn:aws:iam::*:*"

    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "DenyOverwriteOfRetainedObjects",
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:PutObject",
                "Resource": f"arn:aws:s3:::{bucket}/*",
                "Condition": {
                    # Deny if the object already has a retention period remaining
                    "NumericGreaterThan": {
                        "s3:object-lock-remaining-retention-days": "0"
                    }
                },
            }
        ],
    }

    try:
        S3.put_bucket_policy(Bucket=bucket, Policy=json.dumps(policy))
        log("Apply bucket policy: deny PutObject on retained objects", "PASS",
            "Policy applied successfully.")
    except ClientError as e:
        log("Apply bucket policy: deny PutObject on retained objects", "FAIL",
            f"{e.response['Error']['Code']}: {e.response['Error']['Message']}\n"
            "IDrive e2 may not support s3:object-lock-remaining-retention-days condition key.")
        print(f"  [{INFO}] Policy enforcement test skipped (policy could not be applied).")
        return

    # Upload object WITHOUT retention first (policy should allow it)
    try:
        r_no_lock = S3.put_object(Bucket=bucket, Key=key, Body=b"no-retention-data")
        vid_no_lock = r_no_lock.get("VersionId")
        log("PUT object without retention (policy should allow)", "PASS",
            f"versionId={vid_no_lock}")
    except ClientError as e:
        log("PUT object without retention (policy should allow)", "FAIL", str(e))
        return

    # Now upload object WITH retention
    try:
        r_lock = S3.put_object(Bucket=bucket, Key=key, Body=b"with-retention-data",
                               ObjectLockMode="GOVERNANCE",
                               ObjectLockRetainUntilDate=future(5))
        vid_lock = r_lock.get("VersionId")
        log("PUT object with retention (policy should allow — new version, no prior retention)", "PASS",
            f"versionId={vid_lock}")
    except ClientError as e:
        log("PUT object with retention (policy allowed)", "FAIL", str(e))
        vid_lock = None

    # Now try to overwrite the retained version (policy should DENY this)
    if vid_lock:
        try:
            S3.put_object(Bucket=bucket, Key=key, Body=b"overwrite-attempt")
            log("Overwrite of retained key (policy should DENY)", "FAIL",
                "PUT succeeded — bucket policy did NOT block overwrite of retained key.\n"
                "The s3:object-lock-remaining-retention-days condition may not be supported.")
        except ClientError as e:
            err_code = e.response["Error"]["Code"]
            err_msg  = e.response["Error"]["Message"]
            if err_code == "AccessDenied":
                log("Overwrite of retained key (policy DENIED)", "PASS",
                    f"AccessDenied — bucket policy correctly blocked overwrite of retained object.")
            else:
                log("Overwrite of retained key (policy should DENY)", "FAIL",
                    f"Unexpected error: {err_code}: {err_msg}")

    # Cleanup policy then objects
    try:
        S3.delete_bucket_policy(Bucket=bucket)
    except Exception:
        pass
    for vid in filter(None, [vid_no_lock if "vid_no_lock" in dir() else None,
                              vid_lock]):
        cleanup_object(bucket, key, vid)


# ── main ──────────────────────────────────────────────────────────────────────

def print_summary():
    print("\n" + "=" * 68)
    print("SUMMARY")
    print("=" * 68)
    pass_count = sum(1 for r in results if r["status"] == "PASS")
    fail_count = sum(1 for r in results if r["status"] == "FAIL")
    for r in results:
        tag = PASS if r["status"] == "PASS" else FAIL
        print(f"  [{tag}] {r['label']}")
    print(f"\nTotal: {pass_count} passed, {fail_count} failed out of {len(results)} checks")
    print("=" * 68)


def main():
    bucket = f"governance-retention-test-{os.urandom(3).hex()}"
    print("=" * 68)
    print("Governance Retention Validation — IDrive e2")
    print(f"Endpoint : {ENDPOINT}")
    print(f"Bucket   : {bucket}")
    print(f"Timestamp: {datetime.now(timezone.utc).isoformat()}")
    print("=" * 68)

    make_bucket(bucket)

    # Scenario 1 — increase works; returns key+vid for reuse in 2 & 3
    key1, vid1 = scenario_1_increase_retention(bucket)

    # Scenario 2 — decrease without bypass should be blocked
    if key1 and vid1:
        scenario_2_decrease_retention_no_bypass(bucket, key1, vid1)

        # Scenario 3 — decrease WITH bypass header
        scenario_3_decrease_retention_with_bypass(bucket, key1, vid1)

        # cleanup scenario 1/2/3 object
        cleanup_object(bucket, key1, vid1)

    # Scenario 4 — regular PUT with lock header (shorter period)
    scenario_4_regular_put_with_lock_header(bucket)

    # Scenario 5 — plain PUT without any lock/bypass headers
    scenario_5_plain_put_overwrite_version(bucket)

    # Scenario 6 — bucket policy to guard against overwrite
    scenario_6_bucket_policy_deny_put_on_retained(bucket)

    print_summary()

    print("\nAttempting bucket cleanup…")
    delete_bucket_safe(bucket)


if __name__ == "__main__":
    main()
