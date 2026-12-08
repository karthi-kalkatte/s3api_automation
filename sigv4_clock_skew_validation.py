#!/usr/bin/env python3
"""Verify SigV4 clock-skew handling with read-only ListBuckets requests."""

import argparse
import json
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit
from xml.etree import ElementTree

import boto3
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.httpsession import URLLib3Session


class FixedTimestampS3SigV4Auth(S3SigV4Auth):
    def __init__(self, credentials, region, timestamp):
        super().__init__(credentials, "s3", region)
        self.timestamp = timestamp

    def _modify_request_before_signing(self, request):
        request.context["timestamp"] = self.timestamp
        super()._modify_request_before_signing(request)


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


def run_case(http, signing_credentials, endpoint, region, name, offset, expected_status,
             expected_error_code=None):
    timestamp = (datetime.now(timezone.utc) - offset).strftime("%Y%m%dT%H%M%SZ")
    request = AWSRequest(method="GET", url=f"{endpoint.rstrip('/')}/")
    FixedTimestampS3SigV4Auth(signing_credentials, region, timestamp).add_auth(request)
    response = http.send(request.prepare())
    error_code = get_error_code(response) if response.status_code != 200 else None
    passed = (
        response.status_code == expected_status
        and error_code == expected_error_code
    )
    print(json.dumps({
        "case": name,
        "signed_x_amz_date": timestamp,
        "status": response.status_code,
        "error_code": error_code,
        "expected_status": expected_status,
        "expected_error_code": expected_error_code,
        "passed": passed,
        "server_date": response.headers.get("Date"),
        "request_id": response.headers.get("x-amz-request-id"),
    }))
    return passed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider", default="e2")
    parser.add_argument("--credentials-file", default="credentials.json")
    parser.add_argument("--endpoint-url")
    parser.add_argument("--region")
    args = parser.parse_args()

    credentials = load_provider(args.credentials_file, args.provider)
    endpoint = args.endpoint_url or credentials["endpoint_url"]
    region = args.region or credentials["region"]
    parsed_endpoint = urlsplit(endpoint)
    if (
        parsed_endpoint.scheme != "https"
        or not parsed_endpoint.hostname
        or parsed_endpoint.username
        or parsed_endpoint.password
        or parsed_endpoint.query
        or parsed_endpoint.fragment
    ):
        parser.error("endpoint must be an HTTPS URL without user info, query, or fragment")

    session = boto3.Session(
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
        aws_session_token=credentials.get("session_token"),
    )
    signing_credentials = session.get_credentials()
    http = URLLib3Session(timeout=15)

    print(json.dumps({
        "endpoint_host": parsed_endpoint.hostname,
        "signing_region": region,
        "operation": "ListBuckets",
    }))
    passed = [
        run_case(
            http,
            signing_credentials,
            endpoint,
            region,
            "within_skew_window",
            timedelta(minutes=1),
            200,
        ),
        run_case(
            http,
            signing_credentials,
            endpoint,
            region,
            "beyond_skew_window",
            timedelta(minutes=16, seconds=5),
            403,
            "RequestTimeTooSkewed",
        ),
    ]
    return 0 if all(passed) else 1


if __name__ == "__main__":
    raise SystemExit(main())
