#!/usr/bin/env python3
"""Compare ListMultipartUploads marker, ordering, and MaxUploads behavior."""

import argparse
import json
import time
import uuid
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from multipart_part_number_zero_probe import load_provider


def emit(**fields):
    print(json.dumps(fields, sort_keys=True), flush=True)


def listing(client, bucket, labels, case, **params):
    try:
        response = client.list_multipart_uploads(Bucket=bucket, **params)
    except ClientError as error:
        metadata = error.response["ResponseMetadata"]
        result = {
            "case": case,
            "status": metadata["HTTPStatusCode"],
            "error_code": error.response["Error"]["Code"],
            "request_id": metadata.get("RequestId"),
        }
        emit(**result)
        return result

    uploads = response.get("Uploads", [])
    result = {
        "case": case,
        "status": response["ResponseMetadata"]["HTTPStatusCode"],
        "request_id": response["ResponseMetadata"].get("RequestId"),
        "max_uploads": response.get("MaxUploads"),
        "is_truncated": response.get("IsTruncated"),
        "next_key_marker": response.get("NextKeyMarker"),
        "next_upload_id_marker": response.get("NextUploadIdMarker"),
        "uploads": [
            {
                "key": item["Key"],
                "created_index": labels[item["UploadId"]],
                "initiated": item["Initiated"].isoformat(),
            }
            for item in uploads
        ],
    }
    emit(**result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider", choices=("aws", "e2", "edgedrive", "x2"), default="e2")
    parser.add_argument("--credentials-file", default="credentials.json")
    parser.add_argument("--bucket", help="Use an existing empty test bucket; leave it in place")
    args = parser.parse_args()

    credentials = load_provider(args.credentials_file, args.provider)
    endpoint = credentials["endpoint_url"]
    region = credentials["region"]
    parsed = urlsplit(endpoint)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username or parsed.password
        or parsed.query or parsed.fragment
    ):
        parser.error("endpoint must be HTTPS without user info, query or fragment")

    client = boto3.Session(
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
        aws_session_token=credentials.get("session_token"),
    ).client(
        "s3",
        endpoint_url=endpoint,
        region_name=region,
        config=Config(
            connect_timeout=8,
            read_timeout=30,
            retries={"mode": "standard", "total_max_attempts": 3},
            s3={"addressing_style": "path"},
        ),
    )

    bucket = args.bucket or f"mp-compat-{uuid.uuid4().hex[:16]}"
    same_key = "a-same-key"
    later_key = "z-later-key"
    created = []
    labels = {}
    cleanup_errors = []
    created_bucket = False
    emit(provider=args.provider, endpoint_host=parsed.hostname, bucket=bucket)
    try:
        if args.bucket:
            if (
                client.list_objects_v2(Bucket=bucket, MaxKeys=1).get("Contents")
                or client.list_multipart_uploads(Bucket=bucket, MaxUploads=1).get("Uploads")
            ):
                raise ValueError("--bucket must be empty and have no active uploads")
        else:
            create_args = {"Bucket": bucket}
            if region != "us-east-1":
                create_args["CreateBucketConfiguration"] = {
                    "LocationConstraint": region
                }
            client.create_bucket(**create_args)
            created_bucket = True

        for index in range(5):
            upload_id = client.create_multipart_upload(
                Bucket=bucket, Key=same_key
            )["UploadId"]
            created.append((same_key, upload_id))
            labels[upload_id] = index
            if index < 4:
                time.sleep(1.1)
        later_id = client.create_multipart_upload(
            Bucket=bucket, Key=later_key
        )["UploadId"]
        created.append((later_key, later_id))
        labels[later_id] = 5

        baseline = listing(client, bucket, labels, "default")
        if baseline["status"] != 200:
            raise RuntimeError("baseline listing failed; cannot compare markers")
        baseline_ids = [item["created_index"] for item in baseline["uploads"]]
        same_ids = [
            item["UploadId"] for item in client.list_multipart_uploads(
                Bucket=bucket, Prefix=same_key
            ).get("Uploads", [])
        ]
        emit(
            case="same_key_order",
            creation_indices=[labels[upload_id] for upload_id in same_ids],
            chronological=same_ids == [upload_id for _, upload_id in created[:5]],
            lexicographic=same_ids == sorted(same_ids),
        )

        key_only = listing(
            client, bucket, labels, "key_marker_only", KeyMarker=same_key
        )
        if key_only["status"] == 200:
            emit(
                case="key_marker_only_comparison",
                skipped_same_key=all(
                    item["key"] != same_key for item in key_only["uploads"]
                ),
                later_key_present=any(
                    item["key"] == later_key for item in key_only["uploads"]
                ),
            )

        id_only = listing(
            client, bucket, labels, "upload_id_marker_only",
            UploadIdMarker=created[0][1],
        )
        if id_only["status"] == 200:
            emit(
                case="upload_id_marker_only_comparison",
                ignored_marker=(
                    [item["created_index"] for item in id_only["uploads"]]
                    == baseline_ids
                ),
            )

        for maximum in (1001, 10000, 10001, 0):
            listing(
                client, bucket, labels, f"max_uploads_{maximum}",
                MaxUploads=maximum,
            )
    finally:
        for key, upload_id in created:
            try:
                client.abort_multipart_upload(
                    Bucket=bucket, Key=key, UploadId=upload_id
                )
            except (ClientError, BotoCoreError) as error:
                cleanup_errors.append(
                    f"abort {labels[upload_id]}: {type(error).__name__}: {error}"
                )
        if created_bucket:
            try:
                client.delete_bucket(Bucket=bucket)
            except (ClientError, BotoCoreError) as error:
                cleanup_errors.append(f"delete bucket: {type(error).__name__}: {error}")
        emit(case="cleanup", ok=not cleanup_errors, errors=cleanup_errors)

    return 0 if not cleanup_errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
