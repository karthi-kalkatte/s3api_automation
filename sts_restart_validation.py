#!/usr/bin/env python3
"""Validate that one STS token remains usable across a tenant restart."""

import argparse
import json
import os
import sys
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError


TOKEN_DURATION_SECONDS = 15 * 60
DEFAULT_STATE_FILE = os.path.join(os.path.dirname(__file__), "sts_restart_state.json")
CREDS_FILE = os.path.join(os.path.dirname(__file__), "credentials.json")


def utc_now():
    return datetime.now(timezone.utc)


def parse_timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def load_provider(provider):
    with open(CREDS_FILE, "r") as credentials_file:
        all_credentials = json.load(credentials_file)

    if provider not in all_credentials:
        raise ValueError(f"Provider '{provider}' is not present in {CREDS_FILE}")
    return all_credentials[provider]


def endpoint_for_sts(config, override):
    if override:
        return override
    if config.get("sts_endpoint_url"):
        return config["sts_endpoint_url"]

    s3_endpoint = config.get("endpoint_url")
    if s3_endpoint and "amazonaws.com" not in s3_endpoint:
        return s3_endpoint
    return None


def create_sts_client(config, sts_endpoint_url):
    return boto3.client(
        "sts",
        aws_access_key_id=config["access_key"],
        aws_secret_access_key=config["secret_key"],
        region_name=config.get("region", "us-east-1"),
        endpoint_url=sts_endpoint_url,
    )


def validate_bucket(config, bucket):
    client = boto3.client(
        "s3",
        aws_access_key_id=config["access_key"],
        aws_secret_access_key=config["secret_key"],
        region_name=config.get("region", "us-east-1"),
        endpoint_url=config.get("endpoint_url"),
    )
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as error:
        error_code = error.response.get("Error", {}).get("Code")
        if error_code in ("404", "NoSuchBucket"):
            available = [item["Name"] for item in client.list_buckets().get("Buckets", [])]
            names = ", ".join(available) if available else "none"
            raise ValueError(
                f"Bucket '{bucket}' does not exist. Available buckets: {names}"
            ) from error
        raise


def create_s3_client(state):
    credentials = state["credentials"]
    return boto3.client(
        "s3",
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
        aws_session_token=credentials["session_token"],
        region_name=state["region"],
        endpoint_url=state["endpoint_url"],
    )


def assert_put_get(client, bucket, key, body):
    put_response = client.put_object(Bucket=bucket, Key=key, Body=body)
    get_response = client.get_object(Bucket=bucket, Key=key)
    try:
        downloaded = get_response["Body"].read()
    finally:
        get_response["Body"].close()

    if downloaded != body:
        raise RuntimeError(
            f"GET content mismatch for s3://{bucket}/{key}: "
            f"expected {len(body)} bytes, received {len(downloaded)} bytes"
        )
    return put_response.get("ETag", "")


def write_state(path, state):
    with open(path, "w") as state_file:
        json.dump(state, state_file, indent=2)
        state_file.write("\n")
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass


def prepare(args):
    config = load_provider(args.provider)
    bucket = args.bucket or config.get("bucket_name")
    if not bucket:
        raise ValueError("Specify --bucket or add bucket_name to the provider configuration")
    validate_bucket(config, bucket)

    sts_endpoint_url = endpoint_for_sts(config, args.sts_endpoint_url)
    response = create_sts_client(config, sts_endpoint_url).get_session_token(
        DurationSeconds=TOKEN_DURATION_SECONDS
    )
    credentials = response["Credentials"]
    issued_at = utc_now()
    actual_duration = int((credentials["Expiration"] - issued_at).total_seconds())
    if not 840 <= actual_duration <= 960:
        raise RuntimeError(
            "STS returned an unexpected token lifetime: "
            f"{actual_duration} seconds (requested {TOKEN_DURATION_SECONDS})"
        )
    state = {
        "provider": args.provider,
        "bucket": bucket,
        "region": config.get("region", "us-east-1"),
        "endpoint_url": config.get("endpoint_url"),
        "issued_at": issued_at.isoformat(),
        "expires_at": credentials["Expiration"].isoformat(),
        "duration_seconds": TOKEN_DURATION_SECONDS,
        "initial_key": f"sts-restart/{issued_at.strftime('%Y%m%dT%H%M%SZ')}-before.txt",
        "credentials": {
            "access_key": credentials["AccessKeyId"],
            "secret_key": credentials["SecretAccessKey"],
            "session_token": credentials["SessionToken"],
        },
    }

    body = f"STS validation before restart at {issued_at.isoformat()}".encode("utf-8")
    etag = assert_put_get(create_s3_client(state), bucket, state["initial_key"], body)
    write_state(args.state_file, state)

    print(f"PASS: STS token lifetime is {actual_duration} seconds (requested 900)")
    print(f"PASS: PUT and GET succeeded before restart (ETag: {etag})")
    print(f"Token expires at: {state['expires_at']}")
    print(f"State saved to: {args.state_file}")
    print("Restart the tenant manually, then run the verify command with this same state file.")


def verify(args):
    with open(args.state_file, "r") as state_file:
        state = json.load(state_file)

    expires_at = parse_timestamp(state["expires_at"])
    remaining_seconds = int((expires_at - utc_now()).total_seconds())
    print(f"Using original access key ending in: {state['credentials']['access_key'][-4:]}")
    print(f"Token expiry: {state['expires_at']} ({remaining_seconds} seconds remaining)")

    client = create_s3_client(state)
    original_response = client.get_object(Bucket=state["bucket"], Key=state["initial_key"])
    original_response["Body"].close()

    verified_at = utc_now()
    key = f"sts-restart/{verified_at.strftime('%Y%m%dT%H%M%SZ')}-after.txt"
    body = f"STS validation after restart at {verified_at.isoformat()}".encode("utf-8")
    etag = assert_put_get(client, state["bucket"], key, body)

    print("PASS: GET of the pre-restart object succeeded with the original token")
    print(f"PASS: PUT and GET succeeded after restart with the original token (ETag: {etag})")


def build_parser():
    parser = argparse.ArgumentParser(
        description="Test one 15-minute STS token before and after a manual tenant restart."
    )
    parser.add_argument("phase", choices=("prepare", "verify"))
    parser.add_argument("--provider", default="e2", help="credentials.json provider (default: e2)")
    parser.add_argument("--bucket", help="existing bucket used for PUT and GET")
    parser.add_argument(
        "--sts-endpoint-url",
        help="STS endpoint; defaults to sts_endpoint_url or the non-AWS S3 endpoint",
    )
    parser.add_argument("--state-file", default=DEFAULT_STATE_FILE)
    return parser


def main():
    args = build_parser().parse_args()
    try:
        if args.phase == "prepare":
            prepare(args)
        else:
            verify(args)
    except (ClientError, OSError, KeyError, ValueError, RuntimeError) as error:
        print(f"FAIL: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())