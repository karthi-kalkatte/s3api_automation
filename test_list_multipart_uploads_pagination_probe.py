"""Local contract checks for the multipart pagination probe."""

import contextlib
import io
import json
import unittest

from botocore.exceptions import ClientError

from list_multipart_uploads_pagination_probe import run_probe


class FakeS3Client:
    def __init__(self, second_page_error=None):
        self.second_page_error = second_page_error
        self.list_calls = []
        self.aborted = []
        self.created = 0
        self.key = None
        self.buckets_created = []
        self.buckets_deleted = []

    def create_bucket(self, **kwargs):
        self.buckets_created.append(kwargs)

    def create_multipart_upload(self, **kwargs):
        self.created += 1
        self.key = kwargs["Key"]
        return {"UploadId": f"upload-{self.created}"}

    def list_multipart_uploads(self, **kwargs):
        self.list_calls.append(kwargs)
        if len(self.list_calls) == 1:
            return {
                "Uploads": [{"Key": self.key, "UploadId": "upload-1"}],
                "IsTruncated": True,
                "NextKeyMarker": "opaque/key marker",
                "NextUploadIdMarker": "opaque+upload/id",
            }
        if self.second_page_error:
            raise self.second_page_error
        return {
            "Uploads": [{"Key": self.key, "UploadId": "upload-2"}],
            "IsTruncated": False,
        }

    def abort_multipart_upload(self, **kwargs):
        self.aborted.append(kwargs["UploadId"])

    def delete_bucket(self, **kwargs):
        self.buckets_deleted.append(kwargs["Bucket"])


class PaginationProbeTests(unittest.TestCase):
    def test_temporary_bucket_uses_only_max_uploads_and_is_deleted(self):
        client = FakeS3Client()
        with contextlib.redirect_stdout(io.StringIO()):
            passed = run_probe(client, "temp-bucket", "test-key", True, "us-east-1")

        self.assertTrue(passed)
        self.assertEqual(client.list_calls[0], {"Bucket": "temp-bucket", "MaxUploads": 1})
        self.assertEqual(client.buckets_created, [{"Bucket": "temp-bucket"}])
        self.assertEqual(client.buckets_deleted, ["temp-bucket"])

    def test_follows_returned_markers_and_aborts_both_uploads(self):
        client = FakeS3Client()
        with contextlib.redirect_stdout(io.StringIO()):
            passed = run_probe(client, "test-bucket", "test-key", False, "ap-southeast-2")

        self.assertTrue(passed)
        self.assertEqual(client.list_calls[0], {
            "Bucket": "test-bucket", "Prefix": "test-key", "MaxUploads": 1
        })
        self.assertEqual(client.list_calls[1], {
            "Bucket": "test-bucket",
            "Prefix": "test-key",
            "MaxUploads": 1,
            "KeyMarker": "opaque/key marker",
            "UploadIdMarker": "opaque+upload/id",
        })
        self.assertEqual(client.aborted, ["upload-1", "upload-2"])

    def test_reports_second_page_error_and_still_cleans_up(self):
        error = ClientError(
            {
                "Error": {"Code": "InvalidArgument", "Message": "bad marker"},
                "ResponseMetadata": {"HTTPStatusCode": 400, "RequestId": "request-123"},
            },
            "ListMultipartUploads",
        )
        client = FakeS3Client(second_page_error=error)
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            passed = run_probe(client, "test-bucket", "test-key", False, "ap-southeast-2")

        records = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertFalse(passed)
        self.assertEqual(records[1]["stage"], "second_page")
        self.assertEqual(records[1]["error_code"], "InvalidArgument")
        self.assertEqual(records[1]["http_status"], 400)
        self.assertEqual(client.aborted, ["upload-1", "upload-2"])


if __name__ == "__main__":
    unittest.main()
