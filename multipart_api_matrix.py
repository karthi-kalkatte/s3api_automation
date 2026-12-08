#!/usr/bin/env python3
"""Exercise core S3 multipart APIs in a disposable bucket."""

import argparse
import json
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from botocore.httpsession import URLLib3Session

from multipart_part_number_zero_probe import load_provider, upload_part_raw


MIN_PART_SIZE = 5 * 1024 * 1024
ONE_BYTE = b"x"


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def expect_error(operation, status, code=None):
    try:
        operation()
    except ClientError as error:
        actual_status = error.response["ResponseMetadata"]["HTTPStatusCode"]
        actual_code = error.response["Error"]["Code"]
        require(
            actual_status == status and (code is None or actual_code == code),
            f"expected HTTP {status} {code or ''}, got {actual_status} {actual_code}",
        )
        return {"status": actual_status, "error_code": actual_code}
    raise AssertionError(f"expected HTTP {status} {code or ''}, request succeeded")


def expect_terminated_abort(client, bucket, key, upload_id):
    try:
        response = client.abort_multipart_upload(
            Bucket=bucket, Key=key, UploadId=upload_id,
        )
    except ClientError as error:
        actual_status = error.response["ResponseMetadata"]["HTTPStatusCode"]
        actual_code = error.response["Error"]["Code"]
        require(
            actual_status == 404 and actual_code == "NoSuchUpload",
            f"expected 204 or 404 NoSuchUpload, got {actual_status} {actual_code}",
        )
        return {"status": actual_status, "error_code": actual_code}
    actual_status = response["ResponseMetadata"]["HTTPStatusCode"]
    require(
        actual_status == 204,
        f"expected 204 or 404 NoSuchUpload, got {actual_status}",
    )
    return {"status": actual_status}


def race_requests(first, second):
    gate = Barrier(2)

    def send(operation):
        gate.wait(timeout=10)
        try:
            response = operation()
        except ClientError as error:
            return {
                "status": error.response["ResponseMetadata"]["HTTPStatusCode"],
                "error_code": error.response["Error"]["Code"],
            }
        return {"status": response["ResponseMetadata"]["HTTPStatusCode"]}

    with ThreadPoolExecutor(max_workers=2) as pool:
        first_result = pool.submit(send, first)
        second_result = pool.submit(send, second)
        return first_result.result(), second_result.result()


class MultipartMatrix:
    def __init__(self, client, bucket, owns_bucket=False):
        self.client = client
        self.bucket = bucket
        self.owns_bucket = owns_bucket
        self.uploads = set()
        self.results = []
        self.case_results = []

    def check(self, name, operation):
        try:
            detail = operation() or {}
        except ClientError as error:
            metadata = error.response["ResponseMetadata"]
            detail = {
                "http_status": metadata["HTTPStatusCode"],
                "error_code": error.response["Error"]["Code"],
                "request_id": metadata.get("RequestId"),
                "error": str(error),
            }
            passed = False
        except (AssertionError, BotoCoreError) as error:
            detail = {"error": str(error)}
            passed = False
        else:
            passed = True
        self.results.append(passed)
        self.case_results.append({
            "case": name,
            "status": "PASS" if passed else "FAIL",
            "detail": detail,
        })
        print(json.dumps({"case": name, "passed": passed, **detail}), flush=True)

    def start(self, key):
        upload_id = self.client.create_multipart_upload(
            Bucket=self.bucket, Key=key
        )["UploadId"]
        self.uploads.add((key, upload_id))
        return upload_id

    def part(self, key, upload_id, number, body):
        response = self.client.upload_part(
            Bucket=self.bucket, Key=key, UploadId=upload_id,
            PartNumber=number, Body=body,
        )
        return {"PartNumber": number, "ETag": response["ETag"]}

    def finish(self, key, upload_id, parts):
        self.client.complete_multipart_upload(
            Bucket=self.bucket, Key=key, UploadId=upload_id,
            MultipartUpload={"Parts": parts},
        )
        self.uploads.discard((key, upload_id))

    def abort(self, key, upload_id):
        response = self.client.abort_multipart_upload(
            Bucket=self.bucket, Key=key, UploadId=upload_id,
        )
        require(
            response["ResponseMetadata"]["HTTPStatusCode"] == 204,
            "AbortMultipartUpload did not return HTTP 204",
        )
        self.uploads.discard((key, upload_id))
        return {"status": 204}

    def verify_object(self, key, expected):
        head = self.client.head_object(Bucket=self.bucket, Key=key)
        response = self.client.get_object(Bucket=self.bucket, Key=key)
        actual = response["Body"].read()
        require(head["ContentLength"] == len(expected), "HeadObject size mismatch")
        require(actual == expected, "GetObject content mismatch")
        if self.owns_bucket:
            require(
                head.get("ServerSideEncryption") == "AES256",
                "completed multipart object did not inherit AES256 bucket encryption",
            )
        return {"size": len(actual)}

    def cleanup(self):
        errors = []
        try:
            # The bucket is owned by this run, so also find uploads whose create
            # response may have been lost after the server accepted the request.
            for page in self.client.get_paginator("list_multipart_uploads").paginate(
                Bucket=self.bucket
            ):
                for upload in page.get("Uploads", []):
                    self.uploads.add((upload["Key"], upload["UploadId"]))
        except (ClientError, BotoCoreError) as error:
            errors.append(f"list multipart uploads: {error}")
        for key, upload_id in self.uploads:
            try:
                self.client.abort_multipart_upload(
                    Bucket=self.bucket, Key=key, UploadId=upload_id
                )
            except ClientError as error:
                if error.response["Error"]["Code"] != "NoSuchUpload":
                    errors.append(f"abort {key}: {error}")
            except BotoCoreError as error:
                errors.append(f"abort {key}: {error}")

        try:
            for page in self.client.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket
            ):
                for obj in page.get("Contents", []):
                    self.client.delete_object(Bucket=self.bucket, Key=obj["Key"])
        except (ClientError, BotoCoreError) as error:
            errors.append(f"delete objects: {error}")
        if self.owns_bucket:
            try:
                self.client.delete_bucket_encryption(Bucket=self.bucket)
            except ClientError as error:
                if error.response["Error"]["Code"] not in (
                    "ServerSideEncryptionConfigurationNotFoundError", "NoSuchBucket"
                ):
                    errors.append(f"delete bucket encryption: {error}")
            except BotoCoreError as error:
                errors.append(f"delete bucket encryption: {error}")
            try:
                self.client.delete_bucket(Bucket=self.bucket)
            except (ClientError, BotoCoreError) as error:
                errors.append(f"delete bucket: {error}")
        print(json.dumps({"cleanup": "ok" if not errors else errors}), flush=True)
        return not errors


def run_matrix(matrix, http, signing_credentials, endpoint, region):
    client, bucket = matrix.client, matrix.bucket

    matrix.check(
        "create_missing_bucket",
        lambda: expect_error(
            lambda: client.create_multipart_upload(
                Bucket=f"missing-{uuid.uuid4().hex}", Key="missing"
            ), 404, "NoSuchBucket",
        ),
    )

    key = "lifecycle"
    upload_id = matrix.start(key)

    def list_empty_upload():
        uploads = client.list_multipart_uploads(Bucket=bucket, Prefix=key).get(
            "Uploads", []
        )
        require(
            any(u["Key"] == key and u["UploadId"] == upload_id for u in uploads),
            "active upload absent from ListMultipartUploads",
        )
        listed = client.list_parts(Bucket=bucket, Key=key, UploadId=upload_id)
        require(not listed.get("Parts"), "new upload unexpectedly contains parts")
        return {"active_upload_found": True, "parts": 0}

    matrix.check("list_active_upload_and_empty_parts", list_empty_upload)
    matrix.check("abort_active_upload", lambda: matrix.abort(key, upload_id))
    matrix.check(
        "list_parts_after_abort",
        lambda: expect_error(
            lambda: client.list_parts(Bucket=bucket, Key=key, UploadId=upload_id),
            404, "NoSuchUpload",
        ),
    )
    matrix.check(
        "upload_part_after_abort",
        lambda: expect_error(
            lambda: matrix.part(key, upload_id, 1, ONE_BYTE),
            404, "NoSuchUpload",
        ),
    )

    def list_after_abort():
        uploads = client.list_multipart_uploads(Bucket=bucket, Prefix=key).get(
            "Uploads", []
        )
        require(
            not any(u["UploadId"] == upload_id for u in uploads),
            "aborted upload remains listed",
        )

    matrix.check("list_uploads_after_abort", list_after_abort)

    pagination_key = "pagination-same-key"
    pagination_ids = [matrix.start(pagination_key) for _ in range(2)]
    markers = {}

    def first_uploads_page():
        response = client.list_multipart_uploads(Bucket=bucket, MaxUploads=1)
        uploads = response.get("Uploads", [])
        require(
            len(uploads) == 1
            and uploads[0]["Key"] == pagination_key
            and uploads[0]["UploadId"] in pagination_ids
            and response.get("IsTruncated") is True
            and response.get("NextKeyMarker") == pagination_key
            and response.get("NextUploadIdMarker") == uploads[0]["UploadId"],
            "first ListMultipartUploads page or markers are incorrect",
        )
        markers.update(
            KeyMarker=response["NextKeyMarker"],
            UploadIdMarker=response["NextUploadIdMarker"],
        )
        return {
            "http_status": response["ResponseMetadata"]["HTTPStatusCode"],
            "is_truncated": True,
            "markers_present": True,
        }

    def second_uploads_page():
        require(markers, "first-page markers unavailable")
        response = client.list_multipart_uploads(
            Bucket=bucket, MaxUploads=1, **markers,
        )
        uploads = response.get("Uploads", [])
        require(
            len(uploads) == 1
            and uploads[0]["Key"] == pagination_key
            and uploads[0]["UploadId"] in pagination_ids
            and uploads[0]["UploadId"] != markers["UploadIdMarker"]
            and response.get("IsTruncated") is False,
            "second ListMultipartUploads page is missing the other upload",
        )
        return {
            "http_status": response["ResponseMetadata"]["HTTPStatusCode"],
            "is_truncated": False,
            "distinct_upload": True,
        }

    matrix.check("list_uploads_paginated_first_page", first_uploads_page)
    matrix.check("list_uploads_paginated_second_page", second_uploads_page)

    def abort_pagination_uploads():
        for upload_id in pagination_ids:
            matrix.abort(pagination_key, upload_id)
        return {"aborted": len(pagination_ids)}

    matrix.check("abort_pagination_uploads", abort_pagination_uploads)

    def abort_with_parts():
        key = "abort-with-parts"
        upload_id = matrix.start(key)
        parts = [
            matrix.part(key, upload_id, 1, ONE_BYTE),
            matrix.part(key, upload_id, 2, b"y"),
        ]
        listed = client.list_parts(Bucket=bucket, Key=key, UploadId=upload_id)
        require(
            [part["PartNumber"] for part in listed.get("Parts", [])] == [1, 2],
            "parts are missing before abort",
        )
        result = matrix.abort(key, upload_id)
        expect_error(
            lambda: client.list_parts(Bucket=bucket, Key=key, UploadId=upload_id),
            404, "NoSuchUpload",
        )
        require(
            not any(
                upload["UploadId"] == upload_id
                for upload in client.list_multipart_uploads(
                    Bucket=bucket, Prefix=key
                ).get("Uploads", [])
            ),
            "aborted upload with parts remains listed",
        )
        expect_error(
            lambda: client.head_object(Bucket=bucket, Key=key), 404,
        )
        expect_error(
            lambda: matrix.part(key, upload_id, 1, ONE_BYTE),
            404, "NoSuchUpload",
        )
        expect_error(
            lambda: client.complete_multipart_upload(
                Bucket=bucket, Key=key, UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            ), 404, "NoSuchUpload",
        )
        repeated_abort = expect_terminated_abort(client, bucket, key, upload_id)
        return {
            **result, "discarded_parts": 2, "stale_upload_rejected": True,
            "repeated_abort": repeated_abort,
        }

    matrix.check("abort_uploaded_parts_and_reject_stale_id", abort_with_parts)

    def abort_preserves_object():
        key = "abort-over-existing-object"
        original = b"existing object"
        client.put_object(Bucket=bucket, Key=key, Body=original)
        upload_id = matrix.start(key)
        matrix.part(key, upload_id, 1, b"replacement")
        matrix.abort(key, upload_id)
        return matrix.verify_object(key, original)

    matrix.check("abort_preserves_existing_object", abort_preserves_object)

    def abort_one_of_two_uploads():
        key = "two-upload-ids-one-key"
        first_id = matrix.start(key)
        second_id = matrix.start(key)
        matrix.part(key, first_id, 1, b"aborted")
        surviving_part = matrix.part(key, second_id, 1, b"surviving")
        matrix.abort(key, first_id)
        listed = client.list_multipart_uploads(Bucket=bucket, Prefix=key).get(
            "Uploads", []
        )
        active_ids = {
            upload["UploadId"] for upload in listed if upload["Key"] == key
        }
        require(
            first_id not in active_ids and second_id in active_ids,
            "aborting one upload changed the wrong upload ID",
        )
        remaining_parts = client.list_parts(
            Bucket=bucket, Key=key, UploadId=second_id
        ).get("Parts", [])
        require(
            len(remaining_parts) == 1
            and remaining_parts[0]["ETag"] == surviving_part["ETag"],
            "parts of the other upload disappeared",
        )
        matrix.finish(key, second_id, [surviving_part])
        return matrix.verify_object(key, b"surviving")

    matrix.check("abort_one_of_two_uploads_for_same_key", abort_one_of_two_uploads)

    def abort_completed_upload():
        key = "abort-after-complete"
        upload_id = matrix.start(key)
        part = matrix.part(key, upload_id, 1, ONE_BYTE)
        matrix.finish(key, upload_id, [part])
        result = expect_terminated_abort(client, bucket, key, upload_id)
        require(
            not any(
                upload["UploadId"] == upload_id
                for upload in client.list_multipart_uploads(
                    Bucket=bucket, Prefix=key,
                ).get("Uploads", [])
            ),
            "completed upload reappeared after abort",
        )
        matrix.verify_object(key, ONE_BYTE)
        return result

    matrix.check("abort_completed_upload_preserves_object", abort_completed_upload)

    def single_small():
        key = "single-one-byte"
        upload_id = matrix.start(key)
        part = matrix.part(key, upload_id, 1, ONE_BYTE)
        listed = client.list_parts(Bucket=bucket, Key=key, UploadId=upload_id)
        require(
            len(listed.get("Parts", [])) == 1
            and listed["Parts"][0]["PartNumber"] == 1
            and listed["Parts"][0]["Size"] == 1
            and listed["Parts"][0]["ETag"] == part["ETag"],
            "ListParts did not report the uploaded single part",
        )
        matrix.finish(key, upload_id, [part])
        return matrix.verify_object(key, ONE_BYTE)

    matrix.check("single_part_one_byte_complete", single_small)

    def zero_byte():
        key = "single-empty"
        upload_id = matrix.start(key)
        part = matrix.part(key, upload_id, 1, b"")
        matrix.finish(key, upload_id, [part])
        return matrix.verify_object(key, b"")

    matrix.check("single_part_zero_bytes_complete", zero_byte)

    def two_parts():
        key = "two-parts"
        upload_id = matrix.start(key)
        first = b"A" * MIN_PART_SIZE
        last = b"Z"
        parts = [
            matrix.part(key, upload_id, 1, first),
            matrix.part(key, upload_id, 2, last),
        ]
        listed = client.list_parts(
            Bucket=bucket, Key=key, UploadId=upload_id, MaxParts=1
        )
        require(
            listed.get("IsTruncated")
            and len(listed.get("Parts", [])) == 1
            and listed["Parts"][0]["PartNumber"] == 1
            and listed["Parts"][0]["Size"] == len(first)
            and listed["Parts"][0]["ETag"] == parts[0]["ETag"]
            and listed.get("NextPartNumberMarker") == 1,
            "ListParts pagination did not return the first part",
        )
        next_page = client.list_parts(
            Bucket=bucket, Key=key, UploadId=upload_id,
            PartNumberMarker=listed["NextPartNumberMarker"],
        )
        require(
            not next_page.get("IsTruncated")
            and len(next_page.get("Parts", [])) == 1
            and next_page["Parts"][0]["PartNumber"] == 2
            and next_page["Parts"][0]["Size"] == len(last)
            and next_page["Parts"][0]["ETag"] == parts[1]["ETag"],
            "ListParts pagination did not return the final part",
        )
        matrix.finish(key, upload_id, parts)
        result = matrix.verify_object(key, first + last)
        for number, body in ((1, first), (2, last)):
            response = client.get_object(Bucket=bucket, Key=key, PartNumber=number)
            require(response["Body"].read() == body, f"GetObject part {number} mismatch")
        result["part_number_get"] = [1, 2]
        return result

    matrix.check("two_parts_minimum_nonfinal_and_small_last", two_parts)

    def retry_and_reverse_upload():
        key = "out-of-order-and-retry"
        upload_id = matrix.start(key)
        last = b"L"
        matrix.part(key, upload_id, 2, last)
        matrix.part(key, upload_id, 1, b"O" * MIN_PART_SIZE)
        first = matrix.part(key, upload_id, 1, b"N" * MIN_PART_SIZE)
        listed = client.list_parts(Bucket=bucket, Key=key, UploadId=upload_id)
        require(
            [part["PartNumber"] for part in listed.get("Parts", [])] == [1, 2]
            and listed["Parts"][0]["ETag"] == first["ETag"],
            "reuploaded part did not replace part 1",
        )
        last_part = {"PartNumber": 2, "ETag": listed["Parts"][1]["ETag"]}
        matrix.finish(key, upload_id, [first, last_part])
        return matrix.verify_object(key, b"N" * MIN_PART_SIZE + last)

    matrix.check("out_of_order_upload_and_replace_part", retry_and_reverse_upload)

    def copy_part():
        source = "copy-source"
        key = "copy-destination"
        body = b"copied via UploadPartCopy"
        client.put_object(Bucket=bucket, Key=source, Body=body)
        upload_id = matrix.start(key)
        matrix.check(
            "copy_missing_source",
            lambda: expect_error(
                lambda: client.upload_part_copy(
                    Bucket=bucket, Key=key, UploadId=upload_id, PartNumber=1,
                    CopySource={"Bucket": bucket, "Key": "no-such-source"},
                ), 404, "NoSuchKey",
            ),
        )
        response = client.upload_part_copy(
            Bucket=bucket, Key=key, UploadId=upload_id, PartNumber=1,
            CopySource={"Bucket": bucket, "Key": source},
        )
        part = {"PartNumber": 1, "ETag": response["CopyPartResult"]["ETag"]}
        listed = client.list_parts(Bucket=bucket, Key=key, UploadId=upload_id)
        require(
            len(listed.get("Parts", [])) == 1
            and listed["Parts"][0]["ETag"] == part["ETag"],
            "copied part absent from ListParts",
        )
        matrix.finish(key, upload_id, [part])
        return matrix.verify_object(key, body)

    matrix.check("upload_part_copy_and_complete", copy_part)

    def bad_etag():
        key = "invalid-etag"
        upload_id = matrix.start(key)
        matrix.part(key, upload_id, 1, ONE_BYTE)
        return expect_error(
            lambda: matrix.finish(
                key, upload_id,
                [{"PartNumber": 1, "ETag": '"wrong-etag"'}],
            ), 400, "InvalidPart",
        )

    matrix.check("complete_wrong_etag", bad_etag)

    def reverse_order():
        key = "invalid-order"
        upload_id = matrix.start(key)
        first = matrix.part(key, upload_id, 1, b"A" * MIN_PART_SIZE)
        last = matrix.part(key, upload_id, 2, ONE_BYTE)
        return expect_error(
            lambda: matrix.finish(key, upload_id, [last, first]),
            400, "InvalidPartOrder",
        )

    matrix.check("complete_parts_out_of_order", reverse_order)

    def too_small_nonfinal():
        key = "too-small-nonfinal"
        upload_id = matrix.start(key)
        parts = [
            matrix.part(key, upload_id, 1, ONE_BYTE),
            matrix.part(key, upload_id, 2, ONE_BYTE),
        ]
        result = expect_error(
            lambda: matrix.finish(key, upload_id, parts), 400, "EntityTooSmall",
        )
        expect_error(
            lambda: client.head_object(Bucket=bucket, Key=key), 404,
        )
        return result

    matrix.check("complete_nonfinal_part_too_small", too_small_nonfinal)

    def complete_without_parts():
        key = "complete-without-parts"
        upload_id = matrix.start(key)
        result = expect_error(
            lambda: matrix.finish(key, upload_id, []), 400,
        )
        expect_error(lambda: client.head_object(Bucket=bucket, Key=key), 404)
        return result

    matrix.check("complete_without_parts", complete_without_parts)

    def complete_missing_part():
        key = "complete-missing-part"
        upload_id = matrix.start(key)
        matrix.part(key, upload_id, 1, ONE_BYTE)
        result = expect_error(
            lambda: matrix.finish(
                key, upload_id, [{"PartNumber": 2, "ETag": '"missing"'}],
            ), 400, "InvalidPart",
        )
        expect_error(lambda: client.head_object(Bucket=bucket, Key=key), 404)
        return result

    matrix.check("complete_nonexistent_part", complete_missing_part)

    def complete_duplicate_part():
        key = "complete-duplicate-part"
        upload_id = matrix.start(key)
        part = matrix.part(key, upload_id, 1, b"D" * MIN_PART_SIZE)
        try:
            response = client.complete_multipart_upload(
                Bucket=bucket, Key=key, UploadId=upload_id,
                MultipartUpload={"Parts": [part, part]},
            )
        except ClientError as error:
            actual_status = error.response["ResponseMetadata"]["HTTPStatusCode"]
            actual_code = error.response["Error"]["Code"]
            require(
                actual_status == 400 and actual_code == "InvalidPartOrder",
                f"expected 400 InvalidPartOrder, got {actual_status} {actual_code}",
            )
            expect_error(lambda: client.head_object(Bucket=bucket, Key=key), 404)
            return {"status": actual_status, "error_code": actual_code}
        matrix.uploads.discard((key, upload_id))
        size = client.head_object(Bucket=bucket, Key=key)["ContentLength"]
        raise AssertionError(
            "duplicate part accepted: HTTP "
            f"{response['ResponseMetadata']['HTTPStatusCode']}, object_size={size}"
        )

    matrix.check("complete_duplicate_part_number", complete_duplicate_part)

    key = "invalid-part-number"
    upload_id = matrix.start(key)
    for number, expected_status in (
        (1, 200), (1000, 200), (10000, 200),
        (0, 400), (-1, 400), (-100, 400), (10001, 400), ("a", 400), ("b", 400),
    ):
        def part_number_case(number=number, expected_status=expected_status):
            result = upload_part_raw(
                http, signing_credentials, endpoint, region,
                bucket, key, upload_id, number,
            )
            require(
                result["status"] == expected_status,
                f"partNumber={number}: expected {expected_status}, "
                f"got {result['status']} {result['error_code']}",
            )
            return {"part_number": number, **result}

        matrix.check(f"upload_part_number_{number}", part_number_case)

    missing_id = f"missing-{uuid.uuid4().hex}"
    matrix.check(
        "complete_missing_upload",
        lambda: expect_error(
            lambda: client.complete_multipart_upload(
                Bucket=bucket, Key="missing", UploadId=missing_id,
                MultipartUpload={
                    "Parts": [{"PartNumber": 1, "ETag": '"missing"'}]
                },
            ), 404, "NoSuchUpload",
        ),
    )
    matrix.check(
        "abort_missing_upload",
        lambda: expect_error(
            lambda: client.abort_multipart_upload(
                Bucket=bucket, Key="missing", UploadId=missing_id
            ), 404, "NoSuchUpload",
        ),
    )


def run_races(matrix):
    client, bucket = matrix.client, matrix.bucket

    def abort_vs_upload_part():
        key = "race-abort-upload-part"
        upload_id = matrix.start(key)
        upload, abort = race_requests(
            lambda: client.upload_part(
                Bucket=bucket, Key=key, UploadId=upload_id,
                PartNumber=1, Body=b"R" * (64 * 1024),
            ),
            lambda: client.abort_multipart_upload(
                Bucket=bucket, Key=key, UploadId=upload_id,
            ),
        )
        require(abort["status"] == 204, f"abort failed: {abort}")
        require(
            upload["status"] == 200
            or (upload["status"] == 404 and upload.get("error_code") == "NoSuchUpload"),
            f"unexpected concurrent UploadPart result: {upload}",
        )
        expect_terminated_abort(client, bucket, key, upload_id)
        expect_error(
            lambda: client.list_parts(Bucket=bucket, Key=key, UploadId=upload_id),
            404, "NoSuchUpload",
        )
        require(
            not any(
                entry["UploadId"] == upload_id
                for entry in client.list_multipart_uploads(
                    Bucket=bucket, Prefix=key,
                ).get("Uploads", [])
            ),
            "abort/upload race left a listed upload",
        )
        expect_error(lambda: client.head_object(Bucket=bucket, Key=key), 404)
        matrix.uploads.discard((key, upload_id))
        return {"upload_part": upload, "abort": abort, "no_object_or_upload": True}

    matrix.check("race_abort_vs_upload_part", abort_vs_upload_part)

    def abort_vs_complete():
        key = "race-abort-complete"
        upload_id = matrix.start(key)
        body = b"completed in race"
        part = matrix.part(key, upload_id, 1, body)
        complete, abort = race_requests(
            lambda: client.complete_multipart_upload(
                Bucket=bucket, Key=key, UploadId=upload_id,
                MultipartUpload={"Parts": [part]},
            ),
            lambda: client.abort_multipart_upload(
                Bucket=bucket, Key=key, UploadId=upload_id,
            ),
        )
        require(
            abort["status"] == 204
            or (abort["status"] == 404 and abort.get("error_code") == "NoSuchUpload"),
            f"unexpected concurrent AbortMultipartUpload result: {abort}",
        )
        require(
            complete["status"] == 200
            or (complete["status"] == 404
                and complete.get("error_code") == "NoSuchUpload"),
            f"unexpected concurrent CompleteMultipartUpload result: {complete}",
        )
        require(
            complete["status"] == 200 or abort["status"] == 204,
            "neither complete nor abort succeeded",
        )
        expect_error(
            lambda: client.list_parts(Bucket=bucket, Key=key, UploadId=upload_id),
            404, "NoSuchUpload",
        )
        require(
            not any(
                entry["UploadId"] == upload_id
                for entry in client.list_multipart_uploads(
                    Bucket=bucket, Prefix=key,
                ).get("Uploads", [])
            ),
            "abort/complete race left a listed upload",
        )
        if complete["status"] == 200:
            matrix.verify_object(key, body)
        else:
            expect_error(lambda: client.head_object(Bucket=bucket, Key=key), 404)
        matrix.uploads.discard((key, upload_id))
        return {
            "complete": complete, "abort": abort,
            "object_present": complete["status"] == 200,
        }

    matrix.check("race_abort_vs_complete", abort_vs_complete)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider", default="edgedrive")
    parser.add_argument("--credentials-file", default="credentials.json")
    parser.add_argument(
        "--bucket", help="Use an existing empty bucket; test objects are cleaned up and the bucket is kept",
    )
    parser.add_argument(
        "--races", action="store_true",
        help="Also run bounded concurrent abort/upload and abort/complete cases",
    )
    parser.add_argument(
        "--results-json",
        help="Write structured test outcomes to this JSON file",
    )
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
    session = boto3.Session(
        aws_access_key_id=credentials["access_key"],
        aws_secret_access_key=credentials["secret_key"],
        aws_session_token=credentials.get("session_token"),
    )
    client = session.client(
        "s3", region_name=region, endpoint_url=endpoint,
        config=Config(
            connect_timeout=8, read_timeout=60, retries={"max_attempts": 0},
            s3={"addressing_style": "path"},
        ),
    )
    bucket = args.bucket or f"multipart-matrix-{uuid.uuid4().hex[:16]}"
    print(json.dumps({
        "provider": args.provider, "endpoint_host": parsed.hostname,
        "region": region, "bucket": bucket,
    }), flush=True)
    if args.bucket:
        if (
            client.list_objects_v2(Bucket=bucket, MaxKeys=1).get("Contents")
            or client.list_multipart_uploads(Bucket=bucket, MaxUploads=1).get("Uploads")
        ):
            parser.error("--bucket must be empty and have no active uploads")
    else:
        create_args = {"Bucket": bucket}
        if region != "us-east-1":
            create_args["CreateBucketConfiguration"] = {"LocationConstraint": region}
        client.create_bucket(**create_args)
    matrix = MultipartMatrix(client, bucket, owns_bucket=not bool(args.bucket))
    try:
        if matrix.owns_bucket:
            matrix.check(
                "PutBucketEncryption: AES256 for multipart object operations",
                lambda: client.put_bucket_encryption(
                    Bucket=bucket,
                    ServerSideEncryptionConfiguration={"Rules": [{
                        "ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}
                    }]},
                ),
            )
        run_matrix(
            matrix, URLLib3Session(timeout=30),
            session.get_credentials(), endpoint, region,
        )
        if args.races:
            run_races(matrix)
    finally:
        cleanup_ok = matrix.cleanup()
    passed = sum(matrix.results)
    cases = list(matrix.case_results)
    report = {
        "summary": {
            "passed": passed,
            "failed": len(matrix.results) - passed + (0 if cleanup_ok else 1),
            "cleanup_ok": cleanup_ok,
        },
        "cases": cases,
    }
    if args.results_json:
        results_path = Path(args.results_json)
        results_path.parent.mkdir(parents=True, exist_ok=True)
        results_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps({"summary": report["summary"]}))
    return 0 if all(matrix.results) and cleanup_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
