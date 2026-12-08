#!/usr/bin/env python3
"""Run bounded conditional PUT races in a disposable S3 bucket."""

import argparse
import atexit
import json
import os
import ssl
import tempfile
import uuid
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from multipart_part_number_zero_probe import load_provider


def race_puts(client, bucket, key, condition):
    gate = Barrier(2)
    bodies = [f"writer-{i}-{uuid.uuid4().hex}".encode() for i in range(2)]
    header_name, header_value = next(iter(condition.items()))

    def add_condition_header(request, **_kwargs):
        request.headers[header_name] = header_value

    def put(index):
        gate.wait(timeout=10)
        try:
            response = client.put_object(
                Bucket=bucket, Key=key, Body=bodies[index],
            )
            return {
                "writer": index,
                "status": response["ResponseMetadata"]["HTTPStatusCode"],
                "request_id": response["ResponseMetadata"].get("RequestId"),
            }
        except ClientError as error:
            metadata = error.response["ResponseMetadata"]
            return {
                "writer": index,
                "status": metadata["HTTPStatusCode"],
                "error_code": error.response["Error"]["Code"],
                "request_id": metadata.get("RequestId"),
            }

    client.meta.events.register("before-sign.s3.PutObject", add_condition_header)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(put, i) for i in range(2)]
            results = [future.result() for future in futures]
    finally:
        client.meta.events.unregister("before-sign.s3.PutObject", add_condition_header)

    winners = [result for result in results if result["status"] == 200]
    loser_statuses = [result["status"] for result in results if result["status"] != 200]
    try:
        stored_body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError:
        stored_body = None
    body_matches_winner = (
        len(winners) == 1 and stored_body == bodies[winners[0]["writer"]]
    )
    passed = (
        len(winners) == 1
        and loser_statuses in ([409], [412])
        and body_matches_winner
    )
    return {
        "passed": passed,
        "responses": results,
        "body_matches_winner": body_matches_winner,
    }


def none_match_existing_control(client, bucket, key):
    original = b"existing-object"
    client.put_object(Bucket=bucket, Key=key, Body=original)

    def add_condition_header(request, **_kwargs):
        request.headers["If-None-Match"] = "*"

    client.meta.events.register("before-sign.s3.PutObject", add_condition_header)
    try:
        try:
            response = client.put_object(Bucket=bucket, Key=key, Body=b"overwrite")
            status = response["ResponseMetadata"]["HTTPStatusCode"]
            error_code = None
        except ClientError as error:
            status = error.response["ResponseMetadata"]["HTTPStatusCode"]
            error_code = error.response["Error"]["Code"]
    finally:
        client.meta.events.unregister("before-sign.s3.PutObject", add_condition_header)

    body_unchanged = client.get_object(Bucket=bucket, Key=key)["Body"].read() == original
    return {"passed": status == 412 and body_unchanged,
            "status": status, "error_code": error_code,
            "body_unchanged": body_unchanged}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider", default="x2")
    parser.add_argument("--credentials-file", default="credentials.json")
    parser.add_argument(
        "--windows-ca-store", action="store_true",
        help="Trust the Windows root certificate store for TLS verification",
    )
    args = parser.parse_args()

    ca_bundle = None
    if args.windows_ca_store:
        if not hasattr(ssl, "enum_certificates"):
            parser.error("the Windows certificate store is unavailable")
        with tempfile.NamedTemporaryFile(mode="w", suffix=".pem", delete=False) as file:
            ca_bundle = file.name
            for der, encoding, _ in ssl.enum_certificates("ROOT"):
                if encoding == "x509_asn":
                    file.write(ssl.DER_cert_to_PEM_cert(der))
        atexit.register(lambda: os.unlink(ca_bundle))

    credentials = load_provider(args.credentials_file, args.provider)
    endpoint = credentials["endpoint_url"]
    parsed = urlsplit(endpoint)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment):
        parser.error("endpoint must be HTTPS without user info, query or fragment")

    region = credentials["region"]
    client = boto3.Session(
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
        aws_session_token=credentials.get("session_token"),
    ).client(
        "s3", region_name=region, endpoint_url=endpoint, verify=ca_bundle,
        config=Config(
            connect_timeout=8, read_timeout=30,
            retries={"max_attempts": 0},
            max_pool_connections=4,
            s3={"addressing_style": "path"},
        ),
    )
    bucket = f"conditional-race-{uuid.uuid4().hex[:16]}"
    print(json.dumps({"provider": args.provider, "endpoint_host": parsed.hostname,
                      "bucket": bucket}), flush=True)
    create_args = {"Bucket": bucket}
    if region != "us-east-1":
        create_args["CreateBucketConfiguration"] = {"LocationConstraint": region}
    client.create_bucket(**create_args)

    keys = []
    results = []
    control_result = None
    cleanup_ok = True
    try:
        match_key = f"if-match-{uuid.uuid4().hex}"
        keys.append(match_key)
        seed = client.put_object(Bucket=bucket, Key=match_key, Body=b"initial")
        results.append(("if_match", race_puts(
            client, bucket, match_key, {"If-Match": seed["ETag"]},
        )))

        control_key = f"if-none-match-control-{uuid.uuid4().hex}"
        keys.append(control_key)
        control_result = none_match_existing_control(client, bucket, control_key)
        print(json.dumps({"case": "if_none_match_existing_control", **control_result}),
              flush=True)

        none_match_key = f"if-none-match-{uuid.uuid4().hex}"
        keys.append(none_match_key)
        results.append(("if_none_match", race_puts(
            client, bucket, none_match_key, {"If-None-Match": "*"},
        )))
        for name, result in results:
            print(json.dumps({"case": name, **result}), flush=True)
    finally:
        for key in keys:
            try:
                client.delete_object(Bucket=bucket, Key=key)
            except Exception as error:
                cleanup_ok = False
                print(json.dumps({"cleanup_key": key, "error": str(error)}), flush=True)
        try:
            client.delete_bucket(Bucket=bucket)
        except Exception as error:
            cleanup_ok = False
            print(json.dumps({"cleanup_bucket": bucket, "error": str(error)}), flush=True)
        print(json.dumps({"summary": {"passed": sum(r["passed"] for _, r in results),
                                      "total": 2, "cleanup_ok": cleanup_ok}}), flush=True)
    return 0 if (len(results) == 2 and all(r["passed"] for _, r in results)
                 and control_result and control_result["passed"] and cleanup_ok) else 1


if __name__ == "__main__":
    raise SystemExit(main())
