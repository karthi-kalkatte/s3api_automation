#!/usr/bin/env python3
"""Check valid and invalid S3 multipart upload part numbers."""

import argparse
import json
import uuid
from urllib.parse import quote, urlencode, urlsplit
from xml.etree import ElementTree

import boto3
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.httpsession import URLLib3Session


PART_BODY = b"x"
VALID_BOUNDARY_PART_NUMBERS = (1000, 1001)
INVALID_PART_NUMBERS = ("0", "-1", "-100", "a", "b")


def load_provider(credentials_file, provider):
    with open(credentials_file, encoding="utf-8") as source:
        config = json.load(source)
    return config.get(provider, config)


def get_error_code(response):
    try:
        root = ElementTree.fromstring(response.content)
    except ElementTree.ParseError:
        return response.headers.get("x-amz-error-code")

    for element in root.iter():
        if element.tag.rsplit("}", 1)[-1] == "Code":
            return element.text
    return response.headers.get("x-amz-error-code")


def upload_part_raw(http, signing_credentials, endpoint, region, bucket, key,
                    upload_id, part_number):
    query = urlencode({"partNumber": part_number, "uploadId": upload_id})
    url = (
        f"{endpoint.rstrip('/')}/{quote(bucket, safe='')}/"
        f"{quote(key, safe='/~')}?{query}"
    )
    request = AWSRequest(
        method="PUT",
        url=url,
        data=PART_BODY,
        headers={"content-type": "application/octet-stream"},
    )
    S3SigV4Auth(signing_credentials, "s3", region).add_auth(request)
    response = http.send(request.prepare())
    return {
        "status": response.status_code,
        "error_code": get_error_code(response) if response.status_code >= 300 else None,
        "request_id": response.headers.get("x-amz-request-id"),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider", default="e2")
    parser.add_argument("--credentials-file", default="credentials.json")
    parser.add_argument("--bucket", help="Use an existing test bucket instead of creating one")
    args = parser.parse_args()

    credentials = load_provider(args.credentials_file, args.provider)
    endpoint = credentials["endpoint_url"]
    region = credentials["region"]
    parsed_endpoint = urlsplit(endpoint)
    if parsed_endpoint.scheme != "https" or not parsed_endpoint.hostname:
        parser.error("configured endpoint must be an HTTPS URL")

    session = boto3.Session(
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
        aws_session_token=credentials.get("session_token"),
    )
    client = session.client(
        "s3",
        region_name=region,
        endpoint_url=endpoint,
        config=Config(
            connect_timeout=8,
            read_timeout=30,
            retries={"max_attempts": 0},
            s3={"addressing_style": "path"},
        ),
    )
    signing_credentials = session.get_credentials()
    http = URLLib3Session(timeout=30)

    created_bucket = args.bucket is None
    bucket = args.bucket or f"multipart-part-zero-{uuid.uuid4().hex[:16]}"
    key = f"part-number-zero-probe/{uuid.uuid4().hex}"
    bucket_ready = not created_bucket
    upload_id = None

    print(json.dumps({
        "provider": args.provider,
        "endpoint_host": parsed_endpoint.hostname,
        "signing_region": region,
        "operation": "UploadPart",
    }))
    try:
        if created_bucket:
            create_args = {"Bucket": bucket}
            if region != "us-east-1":
                create_args["CreateBucketConfiguration"] = {
                    "LocationConstraint": region
                }
            client.create_bucket(**create_args)
            bucket_ready = True

        upload_id = client.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]

        valid_part = upload_part_raw(
            http, signing_credentials, endpoint, region, bucket, key, upload_id, 1
        )
        print(json.dumps({
            "case": "valid_part_1_control",
            **valid_part,
            "passed": valid_part["status"] == 200,
        }))

        all_valid_accepted = valid_part["status"] == 200
        for part_number in VALID_BOUNDARY_PART_NUMBERS:
            result = upload_part_raw(
                http, signing_credentials, endpoint, region, bucket, key,
                upload_id, part_number,
            )
            accepted = result["status"] == 200
            all_valid_accepted = all_valid_accepted and accepted
            print(json.dumps({
                "case": "valid_part_number",
                "part_number": part_number,
                **result,
                "expected_status": 200,
                "passed": accepted,
            }))

        all_invalid_rejected = True
        for part_number in INVALID_PART_NUMBERS:
            result = upload_part_raw(
                http,
                signing_credentials,
                endpoint,
                region,
                bucket,
                key,
                upload_id,
                part_number,
            )
            rejected = result["status"] == 400
            all_invalid_rejected = all_invalid_rejected and rejected
            print(json.dumps({
                "case": "invalid_part_number",
                "part_number": part_number,
                **result,
                "expected_status": 400,
                "accepted": 200 <= result["status"] < 300,
                "passed": rejected,
            }))
        return 0 if all_valid_accepted and all_invalid_rejected else 1
    finally:
        if bucket_ready:
            try:
                if upload_id is not None:
                    client.abort_multipart_upload(
                        Bucket=bucket, Key=key, UploadId=upload_id
                    )
            finally:
                if created_bucket:
                    client.delete_bucket(Bucket=bucket)
            print(json.dumps({"cleanup": "ok"}))


if __name__ == "__main__":
    raise SystemExit(main())
