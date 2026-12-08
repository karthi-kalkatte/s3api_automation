"""Integration test for IDrive e2 access-key object delete restrictions.

The test creates four bucket-scoped access keys via the reseller API, exercises
DeleteObject and DeleteObjectVersion through boto3, and can optionally repeat
those delete checks with AWS CLI. It then removes its test objects and keys.
It can also create and remove a temporary bucket.
Set S3API_RESELLER_API_TOKEN in the environment before running this test.
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


CREATE_ACCESS_KEY_URL = "https://api.idrivee2.com/api/reseller/v1/create_access_key"
LIST_ACCESS_KEYS_URL = "https://api.idrivee2.com/api/reseller/v1/list_access_keys"
REMOVE_ACCESS_KEY_URL = "https://api.idrivee2.com/api/reseller/v1/remove_access_key"
DEFAULT_EMAIL = "karthika.kravi+e2managed-1@idrive.com"
DEFAULT_STORAGE_DN = "s3.us-west-1.idrivee2.com"
DEFAULT_KEY_NAME = "swdssca"
RESELLER_API_TOKEN = os.environ.get('S3API_RESELLER_API_TOKEN')

FLAG_CASES = (
    (False, False),
    (False, True),
    (True, False),
    (True, True),
)


class TestFailure(Exception):
    """Raised when an expected access-key restriction is not enforced."""


class AwsCliError(RuntimeError):
    def __init__(self, returncode, stderr):
        match = re.search(
            r"An error occurred \(([^)]+)\) when calling [^:]+:\s*(.*)",
            stderr,
            flags=re.DOTALL,
        )
        self.returncode = returncode
        self.code = match.group(1) if match else ""
        self.message = match.group(2).strip() if match else stderr.strip()
        super().__init__(self.message or f"AWS CLI exited with code {returncode}")


def reseller_request(url, api_token, payload):
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "token": api_token,
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            raw = response.read().decode("utf-8")
    except urllib.error.HTTPError as error:
        # Do not include request headers or credentials in diagnostics.
        body = error.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(body)
            if isinstance(parsed, dict):
                if parsed.get("cloudflare_error"):
                    detail_parts = [
                        parsed.get("error_code"),
                        parsed.get("error_name"),
                        parsed.get("detail") or parsed.get("title"),
                        parsed.get("what_you_should_do"),
                    ]
                    detail = "; ".join(str(part) for part in detail_parts if part)
                else:
                    api_error = parsed.get("error", {})
                    if isinstance(api_error, dict):
                        detail = api_error.get("code") or api_error.get("message") or parsed.get("message")
                    else:
                        detail = api_error or parsed.get("message")
                if not detail:
                    detail = f"unrecognized JSON error (fields: {', '.join(sorted(parsed.keys())) or 'none'})"
            elif isinstance(parsed, list):
                detail = f"unrecognized JSON error (array response, {len(parsed)} items)"
            else:
                detail = f"unrecognized JSON error ({type(parsed).__name__})"
        except (TypeError, ValueError):
            content_type = error.headers.get("Content-Type", "unknown")
            detail = f"unrecognized error response (content-type: {content_type})"
        raise RuntimeError(f"Reseller API returned HTTP {error.code}: {detail}") from None
    except urllib.error.URLError as error:
        raise RuntimeError(f"Could not reach reseller API: {error.reason}") from None

    try:
        return json.loads(raw)
    except ValueError:
        raise RuntimeError("Reseller API returned invalid JSON") from None


def create_access_key(api_token, email, storage_dn, key_name, bucket,
                      disable_delete_object, disable_delete_version,
                      disable_delete_bucket=None):
    payload = {
        "email": email,
        "storage_dn": storage_dn,
        "name": key_name,
        "permissions": 2,
        # The API schema expects JSON booleans, not the strings "true"/"false".
        "disable_delete_object": disable_delete_object,
        "disable_delete_version": disable_delete_version,
    }
    if bucket:
        payload["buckets"] = [bucket]
    if disable_delete_bucket is not None:
        payload["disable_delete_bucket"] = disable_delete_bucket
    response = reseller_request(CREATE_ACCESS_KEY_URL, api_token, payload)
    if not isinstance(response, dict):
        raise RuntimeError("Reseller API returned an unexpected create-key response")
    data = response.get("data") or {}
    if not isinstance(data, dict):
        data = {}
    access_key = data.get("access_key")
    secret_key = data.get("secret_key")
    if response.get("created") is not True or not access_key or not secret_key:
        error = response.get("error", {})
        if not isinstance(error, dict):
            error = {}
        detail = error.get("code") or error.get("message") or "missing key credentials in response"
        if response.get("created") is True and access_key:
            try:
                remove_access_key(api_token, email, storage_dn, access_key)
            except Exception:
                detail += "; cleanup of incomplete key also failed"
        raise RuntimeError(f"Could not create access key {key_name}: {detail}")
    return {
        "name": key_name,
        "access_key": access_key,
        "secret_key": secret_key,
        "disable_delete_object": disable_delete_object,
        "disable_delete_version": disable_delete_version,
    }


def remove_access_key(api_token, email, storage_dn, access_key):
    response = reseller_request(
        REMOVE_ACCESS_KEY_URL,
        api_token,
        {"email": email, "storage_dn": storage_dn, "access_key": access_key},
    )
    if response.get("removed") is not True:
        raise RuntimeError("Reseller API did not confirm access-key removal")


def verify_reseller_api_access(api_token, email, storage_dn):
    response = reseller_request(
        LIST_ACCESS_KEYS_URL,
        api_token,
        {"email": email, "storage_dn": storage_dn},
    )
    if not isinstance(response, dict) or not isinstance(response.get("access_keys"), list):
        raise RuntimeError("Reseller API returned an unexpected list-keys response")


def make_s3_client(credentials, storage_dn, region):
    return boto3.client(
        "s3",
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
        region_name=region,
        endpoint_url=s3_endpoint_url(storage_dn),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def s3_endpoint_url(storage_dn):
    endpoint = storage_dn if storage_dn.startswith(("http://", "https://")) else f"https://{storage_dn}"
    return endpoint.rstrip("/")


def run_aws_cli_s3api(aws_executable, credentials, storage_dn, region, operation_args):
    environment = os.environ.copy()
    for name in (
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_SESSION_TOKEN",
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_S3",
    ):
        environment.pop(name, None)
    environment.update({
        "AWS_ACCESS_KEY_ID": credentials["access_key"],
        "AWS_SECRET_ACCESS_KEY": credentials["secret_key"],
        "AWS_DEFAULT_REGION": region,
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_CLI_AUTO_PROMPT": "off",
        "AWS_PAGER": "",
    })

    with tempfile.TemporaryDirectory(prefix="access-key-delete-flags-") as config_dir:
        config_path = os.path.join(config_dir, "config")
        credentials_path = os.path.join(config_dir, "credentials")
        with open(config_path, "w", encoding="utf-8") as config_file:
            config_file.write("[default]\ns3 =\n    addressing_style = path\n")
        with open(credentials_path, "w", encoding="utf-8"):
            pass
        environment["AWS_CONFIG_FILE"] = config_path
        environment["AWS_SHARED_CREDENTIALS_FILE"] = credentials_path

        command = [
            aws_executable,
            "s3api",
            *operation_args,
            "--endpoint-url",
            s3_endpoint_url(storage_dn),
            "--region",
            region,
        ]
        result = subprocess.run(
            command,
            env=environment,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=60,
            check=False,
        )

    if result.returncode:
        raise AwsCliError(result.returncode, result.stderr)
    return result.stdout


def client_error_code(error):
    return error.response.get("Error", {}).get("Code", "")


def is_access_denied(error):
    if isinstance(error, AwsCliError):
        return error.code.lower() in {"accessdenied", "accessdeniedexception", "allaccessdisabled"}
    code = client_error_code(error).lower()
    status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in {"accessdenied", "accessdeniedexception", "allaccessdisabled"} or (
        status == 403 and code not in {"invalidaccesskeyid", "signaturedoesnotmatch"}
    )


def expect_missing(client, bucket, key):
    try:
        client.head_object(Bucket=bucket, Key=key)
    except ClientError as error:
        if client_error_code(error).lower() in {"404", "nosuchkey", "notfound"}:
            return
        raise
    raise TestFailure(f"Expected {key} to be hidden after DeleteObject, but HEAD succeeded")


def object_body(client, bucket, key, version_id=None):
    params = {"Bucket": bucket, "Key": key}
    if version_id is not None:
        params["VersionId"] = version_id
    response = client.get_object(**params)
    try:
        return response["Body"].read()
    finally:
        response["Body"].close()


def versions_for_key(client, bucket, key):
    paginator = client.get_paginator("list_object_versions")
    found = []
    for page in paginator.paginate(Bucket=bucket, Prefix=key):
        for item in page.get("Versions", []) + page.get("DeleteMarkers", []):
            if item.get("Key") == key:
                found.append(item)
    return found


def cleanup_object(client, bucket, key):
    entries = [
        {"Key": key, "VersionId": item["VersionId"]}
        for item in versions_for_key(client, bucket, key)
        if item.get("VersionId") is not None
    ]
    if not entries:
        return
    for start in range(0, len(entries), 1000):
        response = client.delete_objects(
            Bucket=bucket,
            Delete={"Objects": entries[start:start + 1000], "Quiet": True},
        )
        errors = response.get("Errors", [])
        if errors:
            raise RuntimeError(f"Could not clean test object {key}: {errors[0].get('Code', 'delete failed')}")


def create_bucket(client, bucket, region):
    create_args = {"Bucket": bucket}
    if region != "us-east-1":
        create_args["CreateBucketConfiguration"] = {"LocationConstraint": region}
    client.create_bucket(**create_args)


def enable_bucket_versioning(client, bucket):
    client.put_bucket_versioning(
        Bucket=bucket,
        VersioningConfiguration={"Status": "Enabled"},
    )

    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if client.get_bucket_versioning(Bucket=bucket).get("Status") == "Enabled":
            return
        time.sleep(1)
    raise RuntimeError("Versioning did not become enabled on the new test bucket")


def delete_bucket_contents(client, bucket):
    paginator = client.get_paginator("list_object_versions")
    entries = []
    for page in paginator.paginate(Bucket=bucket):
        for item in page.get("Versions", []) + page.get("DeleteMarkers", []):
            if item.get("VersionId") is not None:
                entries.append({"Key": item["Key"], "VersionId": item["VersionId"]})
    for start in range(0, len(entries), 1000):
        response = client.delete_objects(
            Bucket=bucket,
            Delete={"Objects": entries[start:start + 1000], "Quiet": True},
        )
        errors = response.get("Errors", [])
        if errors:
            raise RuntimeError(f"Could not empty temporary bucket: {errors[0].get('Code', 'delete failed')}")
    client.delete_bucket(Bucket=bucket)


def verify_object_delete(client, admin_client, bucket, key, disabled, payload):
    client.put_object(Bucket=bucket, Key=key, Body=payload)
    try:
        client.delete_object(Bucket=bucket, Key=key)
    except ClientError as error:
        if not disabled or not is_access_denied(error):
            raise
        if object_body(admin_client, bucket, key) != payload:
            raise TestFailure("Object changed after the API denied DeleteObject")
        return "blocked as expected; object remains readable"

    if disabled:
        raise TestFailure("DeleteObject succeeded while disable_delete_object=true")
    expect_missing(admin_client, bucket, key)
    return "allowed as expected; object is no longer current"


def verify_version_delete(client, admin_client, bucket, key, disabled):
    first_payload = b"version-one-delete-flag-test"
    second_payload = b"version-two-delete-flag-test"
    first = client.put_object(Bucket=bucket, Key=key, Body=first_payload)
    second = client.put_object(Bucket=bucket, Key=key, Body=second_payload)
    first_version = first.get("VersionId")
    second_version = second.get("VersionId")
    if not first_version or not second_version:
        raise TestFailure("The bucket did not return version IDs; use a versioning-enabled bucket")

    try:
        client.delete_object(Bucket=bucket, Key=key, VersionId=first_version)
    except ClientError as error:
        if not disabled or not is_access_denied(error):
            raise
        remaining = {item.get("VersionId") for item in versions_for_key(admin_client, bucket, key)}
        if first_version not in remaining:
            raise TestFailure("Denied DeleteObjectVersion removed the target version")
        if object_body(admin_client, bucket, key, first_version) != first_payload:
            raise TestFailure("The protected object version content changed")
        return "blocked as expected; target version remains readable"

    if disabled:
        raise TestFailure("DeleteObjectVersion succeeded while disable_delete_version=true")
    remaining = {item.get("VersionId") for item in versions_for_key(admin_client, bucket, key)}
    if first_version in remaining:
        raise TestFailure("DeleteObjectVersion returned success but the target version still exists")
    if object_body(admin_client, bucket, key) != second_payload:
        raise TestFailure("Deleting the older version changed the current object")
    return "allowed as expected; target version is gone"


def verify_object_delete_with_aws_cli(
    aws_executable, credentials, storage_dn, region, admin_client, bucket, key, disabled, payload,
):
    client = make_s3_client(credentials, storage_dn, region)
    client.put_object(Bucket=bucket, Key=key, Body=payload)
    try:
        run_aws_cli_s3api(
            aws_executable,
            credentials,
            storage_dn,
            region,
            ["delete-object", "--bucket", bucket, "--key", key],
        )
    except AwsCliError as error:
        if not disabled or not is_access_denied(error):
            raise
        if object_body(admin_client, bucket, key) != payload:
            raise TestFailure("Object changed after the AWS CLI DeleteObject request was denied")
        return "blocked as expected; object remains readable"

    if disabled:
        raise TestFailure("AWS CLI DeleteObject succeeded while disable_delete_object=true")
    expect_missing(admin_client, bucket, key)
    return "allowed as expected; object is no longer current"


def verify_version_delete_with_aws_cli(
    aws_executable, credentials, storage_dn, region, admin_client, bucket, key, disabled,
):
    client = make_s3_client(credentials, storage_dn, region)
    first_payload = b"aws-cli-version-one-delete-flag-test"
    second_payload = b"aws-cli-version-two-delete-flag-test"
    first = client.put_object(Bucket=bucket, Key=key, Body=first_payload)
    client.put_object(Bucket=bucket, Key=key, Body=second_payload)
    first_version = first.get("VersionId")
    if not first_version:
        raise TestFailure("The bucket did not return a version ID; use a versioning-enabled bucket")

    try:
        run_aws_cli_s3api(
            aws_executable,
            credentials,
            storage_dn,
            region,
            [
                "delete-object",
                "--bucket",
                bucket,
                "--key",
                key,
                "--version-id",
                first_version,
            ],
        )
    except AwsCliError as error:
        if not disabled or not is_access_denied(error):
            raise
        remaining = {item.get("VersionId") for item in versions_for_key(admin_client, bucket, key)}
        if first_version not in remaining:
            raise TestFailure("Denied AWS CLI DeleteObjectVersion removed the target version")
        if object_body(admin_client, bucket, key, first_version) != first_payload:
            raise TestFailure("The protected object version content changed")
        return "blocked as expected; target version remains readable"

    if disabled:
        raise TestFailure("AWS CLI DeleteObjectVersion succeeded while disable_delete_version=true")
    remaining = {item.get("VersionId") for item in versions_for_key(admin_client, bucket, key)}
    if first_version in remaining:
        raise TestFailure("AWS CLI DeleteObjectVersion returned success but the target version still exists")
    if object_body(admin_client, bucket, key) != second_payload:
        raise TestFailure("Deleting the older version changed the current object")
    return "allowed as expected; target version is gone"


def run(args):
    aws_cli_path = shutil.which("aws") if args.aws_cli else None
    if args.aws_cli and not aws_cli_path:
        raise RuntimeError("AWS CLI was requested but `aws` was not found on PATH")

    token = RESELLER_API_TOKEN
    if not token:
        raise RuntimeError(
            'Set S3API_RESELLER_API_TOKEN before running this reseller API test'
        )

    run_id = uuid.uuid4().hex[:12]
    credentials = []
    bootstrap_credentials = None
    bootstrap_client = None
    bucket = args.bucket
    bucket_created = False
    object_keys = []
    results = []

    try:
        verify_reseller_api_access(token, args.email, args.storage_dn)
        print("Reseller API token accepted; proceeding with temporary test resources.")
        if args.create_bucket:
            setup_suffix = f"setup-{run_id}"
            setup_name = f"{args.key_name[:64 - len(setup_suffix) - 1]}-{setup_suffix}"
            print(f"Creating temporary setup key {setup_name}")
            bootstrap_credentials = create_access_key(
                token,
                args.email,
                args.storage_dn,
                setup_name,
                None,
                False,
                False,
                disable_delete_bucket=False,
            )
            bootstrap_client = make_s3_client(bootstrap_credentials, args.storage_dn, args.region)
            bucket = f"{args.key_name.lower().replace('_', '-')[:20]}-delete-flags-{run_id}"
            print(f"Creating temporary versioned bucket {bucket}")
            create_bucket(bootstrap_client, bucket, args.region)
            bucket_created = True
            enable_bucket_versioning(bootstrap_client, bucket)
        else:
            print(f"Bucket: {bucket}")
            print("Checking the existing bucket; the test requires versioning to be enabled.")

        for delete_object_disabled, delete_version_disabled in FLAG_CASES:
            suffix = f"do{int(delete_object_disabled)}-dv{int(delete_version_disabled)}-{run_id}"
            name = f"{args.key_name[:64 - len(suffix) - 1]}-{suffix}"
            key_bucket = None if args.unscoped_keys else bucket
            scope = "unscoped" if args.unscoped_keys else f"scoped to {bucket}"
            print(f"Creating {scope} key {name} "
                  f"(disable_delete_object={str(delete_object_disabled).lower()}, "
                  f"disable_delete_version={str(delete_version_disabled).lower()})")
            credentials.append(create_access_key(
                token,
                args.email,
                args.storage_dn,
                name,
                key_bucket,
                delete_object_disabled,
                delete_version_disabled,
            ))

        # The first case (both restrictions off) is also used only to clean up
        # this run's objects. Matrix keys are scoped to the selected bucket.
        admin_client = bootstrap_client or make_s3_client(credentials[0], args.storage_dn, args.region)
        versioning = admin_client.get_bucket_versioning(Bucket=bucket)
        if versioning.get("Status") != "Enabled":
            raise RuntimeError("The selected bucket is not versioned")

        for key_credentials in credentials:
            label = (f"disable_delete_object={str(key_credentials['disable_delete_object']).lower()}, "
                     f"disable_delete_version={str(key_credentials['disable_delete_version']).lower()}")
            s3 = make_s3_client(key_credentials, args.storage_dn, args.region)
            if aws_cli_path:
                cli_object_key = f"access-key-delete-flags/{run_id}/aws-cli-delete-object-{len(results)}"
                object_keys.append(cli_object_key)
                try:
                    cli_object_result = verify_object_delete_with_aws_cli(
                        aws_cli_path,
                        key_credentials,
                        args.storage_dn,
                        args.region,
                        admin_client,
                        bucket,
                        cli_object_key,
                        key_credentials["disable_delete_object"],
                        b"aws-cli-object-delete-flag-test",
                    )
                    results.append((f"AWS CLI DeleteObject [{label}]", True, cli_object_result))
                except Exception as error:
                    expected = "blocked" if key_credentials["disable_delete_object"] else "allowed"
                    results.append((
                        f"AWS CLI DeleteObject [{label}]",
                        False,
                        f"expected {expected}; got {error_summary(error)}",
                    ))

                cli_version_key = f"access-key-delete-flags/{run_id}/aws-cli-delete-version-{len(results)}"
                object_keys.append(cli_version_key)
                try:
                    cli_version_result = verify_version_delete_with_aws_cli(
                        aws_cli_path,
                        key_credentials,
                        args.storage_dn,
                        args.region,
                        admin_client,
                        bucket,
                        cli_version_key,
                        key_credentials["disable_delete_version"],
                    )
                    results.append((f"AWS CLI DeleteObjectVersion [{label}]", True, cli_version_result))
                except Exception as error:
                    expected = "blocked" if key_credentials["disable_delete_version"] else "allowed"
                    results.append((
                        f"AWS CLI DeleteObjectVersion [{label}]",
                        False,
                        f"expected {expected}; got {error_summary(error)}",
                    ))

            object_key = f"access-key-delete-flags/{run_id}/delete-object-{len(results)}"
            object_keys.append(object_key)
            try:
                object_result = verify_object_delete(
                    s3, admin_client, bucket, object_key,
                    key_credentials["disable_delete_object"], b"object-delete-flag-test",
                )
                results.append((f"DeleteObject [{label}]", True, object_result))
            except Exception as error:
                expected = "blocked" if key_credentials["disable_delete_object"] else "allowed"
                results.append((
                    f"DeleteObject [{label}]",
                    False,
                    f"expected {expected}; got {error_summary(error)}",
                ))

            version_key = f"access-key-delete-flags/{run_id}/delete-version-{len(results)}"
            object_keys.append(version_key)
            try:
                version_result = verify_version_delete(
                    s3, admin_client, bucket, version_key,
                    key_credentials["disable_delete_version"],
                )
                results.append((f"DeleteObjectVersion [{label}]", True, version_result))
            except Exception as error:
                expected = "blocked" if key_credentials["disable_delete_version"] else "allowed"
                results.append((
                    f"DeleteObjectVersion [{label}]",
                    False,
                    f"expected {expected}; got {error_summary(error)}",
                ))

        return results
    finally:
        if bootstrap_client is None and credentials:
            try:
                admin_client = make_s3_client(credentials[0], args.storage_dn, args.region)
            except Exception as error:
                admin_client = None
                print(f"CLEANUP WARNING: could not initialize cleanup client: {error_summary(error)}")
            if admin_client is not None:
                for key in object_keys:
                    try:
                        cleanup_object(admin_client, bucket, key)
                    except Exception as error:
                        print(f"CLEANUP WARNING: object {key}: {error_summary(error)}")
        elif bootstrap_client is not None:
            for key in object_keys:
                try:
                    cleanup_object(bootstrap_client, bucket, key)
                except Exception as error:
                    print(f"CLEANUP WARNING: object {key}: {error_summary(error)}")

        if bucket_created and bootstrap_client is not None:
            try:
                delete_bucket_contents(bootstrap_client, bucket)
                print(f"Removed temporary bucket {bucket}")
            except Exception as error:
                print(f"CLEANUP WARNING: temporary bucket {bucket}: {error_summary(error)}")
        for key_credentials in reversed(credentials):
            try:
                remove_access_key(token, args.email, args.storage_dn, key_credentials["access_key"])
                print(f"Removed test access key {key_credentials['name']}")
            except Exception as error:
                print(f"CLEANUP WARNING: access key {key_credentials['name']}: {error_summary(error)}")
        if bootstrap_credentials is not None:
            try:
                remove_access_key(token, args.email, args.storage_dn, bootstrap_credentials["access_key"])
                print(f"Removed setup access key {bootstrap_credentials['name']}")
            except Exception as error:
                print(f"CLEANUP WARNING: setup access key {bootstrap_credentials['name']}: {error_summary(error)}")


def error_summary(error):
    if isinstance(error, AwsCliError):
        code = error.code or "AWS CLI error"
        return f"{code} (exit {error.returncode}): {error.message}"
    if isinstance(error, ClientError):
        details = error.response.get("Error", {})
        code = details.get("Code") or "S3 error"
        message = details.get("Message")
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        summary = f"{code} (HTTP {status})" if status else code
        return f"{summary}: {message}" if message else summary
    return f"{type(error).__name__}: {error}"


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    bucket_group = parser.add_mutually_exclusive_group(required=True)
    bucket_group.add_argument("--bucket", help="Existing bucket with versioning enabled")
    bucket_group.add_argument("--create-bucket", action="store_true",
                              help="Create and remove a temporary versioned bucket")
    parser.add_argument("--email", default=DEFAULT_EMAIL, help="Storage user's reseller account email")
    parser.add_argument("--storage-dn", default=DEFAULT_STORAGE_DN, help="S3 endpoint/storage DN")
    parser.add_argument("--region", default="us-west-1", help="S3 signing region")
    parser.add_argument("--key-name", default=DEFAULT_KEY_NAME, help="Base name for the four temporary keys")
    parser.add_argument("--aws-cli", action="store_true",
                        help="Also test delete operations through AWS CLI using the temporary keys")
    parser.add_argument("--unscoped-keys", action="store_true",
                        help="Create test keys without a bucket restriction")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    try:
        results = run(args)
    except Exception as error:
        print(f"FATAL: {error_summary(error)}")
        return 1

    print("\nDeletion flag test results")
    for name, passed, detail in results:
        print(f"{'PASS' if passed else 'FAIL'}: {name}: {detail}")
    failed = sum(1 for _, passed, _ in results if not passed)
    print(f"\n{len(results) - failed}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
