"""Reproduce PROD-660 with isolated objects on an IDrive e2 endpoint.

Run with ``python probe_prod_660.py``. By default, the script creates and
removes a temporary bucket. Pass ``--bucket`` to use an existing bucket; only
the uniquely named objects created by this script will be removed.
"""

import argparse
import json
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider", default="e2")
    parser.add_argument("--bucket")
    parser.add_argument("--endpoint-url")
    parser.add_argument("--region")
    args = parser.parse_args()

    with open("credentials.json", encoding="utf-8") as source:
        credentials = json.load(source)[args.provider]

    region = args.region or credentials["region"]
    endpoint = args.endpoint_url or credentials["endpoint_url"]
    client = boto3.client(
        "s3",
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
        region_name=region,
        endpoint_url=endpoint,
        config=Config(connect_timeout=8, read_timeout=15, retries={"max_attempts": 0}),
    )

    captured_headers = []

    def record_header(request, **_kwargs):
        header = request.headers.get("If-Match")
        if isinstance(header, bytes):
            header = header.decode("ascii")
        captured_headers.append(header)

    client.meta.events.register("before-send.s3.PutObject", record_header)

    bucket = args.bucket or f"prod-660-probe-{uuid.uuid4().hex[:16]}"
    created_bucket = not args.bucket
    key = f"prod-660/{uuid.uuid4().hex}"
    missing_key = f"{key}-missing"
    keys_to_clean = {key, missing_key}
    bucket_ready = False

    print(json.dumps({"endpoint": endpoint, "region": region, "bucket": bucket, "key": key}))
    try:
        if created_bucket:
            create_args = {"Bucket": bucket}
            if region != "us-east-1":
                create_args["CreateBucketConfiguration"] = {"LocationConstraint": region}
            client.create_bucket(**create_args)
        bucket_ready = True

        client.put_object(Bucket=bucket, Key=key, Body=b"initial PROD-660 probe")
        initial = client.head_object(Bucket=bucket, Key=key)
        print(json.dumps({"case": "initial", "head_status": initial["ResponseMetadata"]["HTTPStatusCode"]}))

        cases = [
            ("exact_etag", key, initial["ETag"], b"exact ETag overwrite"),
            ("wildcard", key, "*", b"wildcard overwrite"),
            ("escaped_wildcard", key, r"\*", b"escaped wildcard overwrite"),
            ("wildcard_missing_object", missing_key, "*", b"missing object probe"),
        ]
        for name, target_key, condition, body in cases:
            sent_before = len(captured_headers)
            try:
                response = client.put_object(
                    Bucket=bucket, Key=target_key, Body=body, IfMatch=condition
                )
                status = response["ResponseMetadata"]["HTTPStatusCode"]
                code = None
            except ClientError as error:
                status = error.response["ResponseMetadata"]["HTTPStatusCode"]
                code = error.response["Error"]["Code"]

            sent = captured_headers[sent_before:] or [None]
            result = {
                "case": name,
                "sent_if_match": sent[-1],
                "status": status,
                "error_code": code,
            }
            if target_key == key:
                result["object_matches_attempt"] = client.get_object(
                    Bucket=bucket, Key=key
                )["Body"].read() == body
            print(json.dumps(result))
    finally:
        if bucket_ready:
            cleanup_errors = []
            for target_key in keys_to_clean:
                try:
                    client.delete_object(Bucket=bucket, Key=target_key)
                except Exception as error:
                    cleanup_errors.append(f"{target_key}: {type(error).__name__}: {error}")
            if created_bucket and not cleanup_errors:
                try:
                    client.delete_bucket(Bucket=bucket)
                except Exception as error:
                    # A timed-out DELETE may still complete on the server.
                    try:
                        still_exists = any(
                            item["Name"] == bucket
                            for item in client.list_buckets().get("Buckets", [])
                        )
                    except Exception:
                        still_exists = True
                    if still_exists:
                        cleanup_errors.append(f"bucket: {type(error).__name__}: {error}")
            print(json.dumps({"cleanup": "ok" if not cleanup_errors else cleanup_errors}))


if __name__ == "__main__":
    main()
