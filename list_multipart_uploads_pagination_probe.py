#!/usr/bin/env python3
"""Reproduce ListMultipartUploads pagination for two uploads of the same key."""

import argparse
import json
import uuid
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def emit(**fields):
    print(json.dumps(fields, default=str, sort_keys=True))


def error_details(error):
    if isinstance(error, ClientError):
        metadata = error.response.get("ResponseMetadata", {})
        s3_error = error.response.get("Error", {})
        return {
            "error_code": s3_error.get("Code"),
            "error_message": s3_error.get("Message"),
            "http_status": metadata.get("HTTPStatusCode"),
            "request_id": metadata.get("RequestId"),
        }
    return {"error_type": type(error).__name__, "error_message": str(error)}


def load_provider(credentials_file, provider):
    with open(credentials_file, encoding="utf-8") as source:
        config = json.load(source)
    return config.get(provider, config)


def make_session(args, credentials):
    if args.profile:
        return boto3.Session(profile_name=args.profile)
    return boto3.Session(
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
        aws_session_token=credentials.get("session_token"),
    )


def run_probe(client, bucket, key, create_bucket, region):
    created_bucket = False
    upload_ids = []
    passed = False
    stage = "create_bucket"
    cleanup_errors = []

    try:
        if create_bucket:
            create_args = {"Bucket": bucket}
            if region != "us-east-1":
                create_args["CreateBucketConfiguration"] = {
                    "LocationConstraint": region
                }
            client.create_bucket(**create_args)
            created_bucket = True

        stage = "create_multipart_upload"
        for _ in range(2):
            upload_ids.append(
                client.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]
            )

        list_args = {"Bucket": bucket, "MaxUploads": 1}
        if not create_bucket:
            # An existing bucket may contain unrelated uploads.
            list_args["Prefix"] = key

        stage = "first_page"
        first = client.list_multipart_uploads(**list_args)
        first_uploads = first.get("Uploads", [])
        key_marker = first.get("NextKeyMarker")
        upload_id_marker = first.get("NextUploadIdMarker")
        first_valid = (
            len(first_uploads) == 1
            and first_uploads[0].get("Key") == key
            and first_uploads[0].get("UploadId") in upload_ids
            and first.get("IsTruncated") is True
            and bool(key_marker)
            and bool(upload_id_marker)
        )
        emit(
            stage=stage,
            http_status=first.get("ResponseMetadata", {}).get("HTTPStatusCode"),
            request_id=first.get("ResponseMetadata", {}).get("RequestId"),
            upload_ids=[item.get("UploadId") for item in first_uploads],
            is_truncated=first.get("IsTruncated"),
            next_key_marker=key_marker,
            next_upload_id_marker=upload_id_marker,
            passed=first_valid,
        )

        if first_valid:
            stage = "second_page"
            second = client.list_multipart_uploads(
                **list_args, KeyMarker=key_marker, UploadIdMarker=upload_id_marker
            )
            second_uploads = second.get("Uploads", [])
            passed = (
                len(second_uploads) == 1
                and second_uploads[0].get("Key") == key
                and second_uploads[0].get("UploadId") in upload_ids
                and second_uploads[0].get("UploadId")
                != first_uploads[0].get("UploadId")
                and second.get("IsTruncated") is False
            )
            emit(
                stage=stage,
                http_status=second.get("ResponseMetadata", {}).get("HTTPStatusCode"),
                request_id=second.get("ResponseMetadata", {}).get("RequestId"),
                upload_ids=[item.get("UploadId") for item in second_uploads],
                is_truncated=second.get("IsTruncated"),
                passed=passed,
            )
    except Exception as error:
        emit(stage=stage, passed=False, **error_details(error))
    finally:
        for upload_id in upload_ids:
            try:
                client.abort_multipart_upload(
                    Bucket=bucket, Key=key, UploadId=upload_id
                )
            except Exception as error:
                cleanup_errors.append({"upload_id": upload_id, **error_details(error)})
        if created_bucket:
            try:
                client.delete_bucket(Bucket=bucket)
            except Exception as error:
                cleanup_errors.append({"bucket": bucket, **error_details(error)})
        emit(stage="cleanup", passed=not cleanup_errors, errors=cleanup_errors)

    return passed and not cleanup_errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", help="Use an AWS profile for credentials")
    parser.add_argument("--credentials-file", default="credentials.json")
    parser.add_argument("--provider", default="e2", help="Provider key in --credentials-file")
    parser.add_argument("--endpoint-url", help="Override the provider endpoint")
    parser.add_argument("--region", help="Override the provider signing region")
    parser.add_argument("--ca-bundle", help="PEM bundle for TLS certificate validation")
    parser.add_argument("--bucket", help="Existing test bucket; otherwise create a temporary bucket")
    args = parser.parse_args()

    try:
        credentials = load_provider(args.credentials_file, args.provider)
        endpoint_url = args.endpoint_url or credentials["endpoint_url"]
        region = args.region or credentials["region"]
    except Exception as error:
        emit(stage="configuration", passed=False, **error_details(error))
        return 2

    endpoint = urlsplit(endpoint_url)
    if (
        endpoint.scheme != "https"
        or not endpoint.hostname
        or endpoint.username
        or endpoint.password
        or endpoint.query
        or endpoint.fragment
    ):
        parser.error("--endpoint-url must be an HTTPS URL without user info, query, or fragment")

    bucket = args.bucket or f"multipart-pagination-{uuid.uuid4().hex[:16]}"
    key = f"multipart-pagination/{uuid.uuid4().hex}"
    try:
        client = make_session(args, credentials).client(
            "s3",
            region_name=region,
            endpoint_url=endpoint_url,
            verify=args.ca_bundle or True,
            config=Config(
                connect_timeout=8,
                read_timeout=30,
                retries={"total_max_attempts": 1},
                s3={"addressing_style": "path"},
            ),
        )
    except Exception as error:
        emit(stage="client_setup", passed=False, **error_details(error))
        return 2

    emit(
        stage="setup",
        provider=args.provider,
        endpoint_host=endpoint.hostname,
        signing_region=region,
        bucket=bucket,
        key=key,
    )
    return 0 if run_probe(client, bucket, key, args.bucket is None, region) else 1


if __name__ == "__main__":
    raise SystemExit(main())
