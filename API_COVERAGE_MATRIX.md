# S3 API coverage map

This inventory uses every generic S3 operation in Botocore 1.44.19 as its
baseline. `S3Config` still selects IDrive e2 by default. Fourteen actions are
configured as provider skips for this run; the audit reports them explicitly
without treating them as missing coverage. Run `python api_sdk_coverage_audit.py` to compare source calls with the
installed model. The audit verifies that each in-scope action appears in test
source; it does not claim that each call has every positive, negative, and
boundary case yet. Install `requirements.txt` before running it; the audit
requires this minimum version because it adds the generic `GetPart` operation.

The audited model has 119 SDK operations: 83 generic S3 operations are in
scope, 22 AWS-specific operations are excluded, and 14 provider skips are
configured. The provider skips cover bucket/object ACL, transfer acceleration,
Analytics, and Metrics configuration actions. They remain visible in reports
as skipped. The AWS-only exclusions are listed in `api_sdk_coverage_audit.py`:
S3 Metadata and annotation APIs, S3 Express directory bucket APIs, bucket
ABAC and default storage-class APIs, KMS object encryption updates, and Object
Lambda response handling. These depend on AWS
products or services outside a general S3-compatible endpoint ([S3 Metadata](https://docs.aws.amazon.com/AmazonS3/latest/userguide/metadata-tables-overview.html),
[directory bucket APIs](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-express-APIs.html),
[bucket ABAC](https://docs.aws.amazon.com/AmazonS3/latest/userguide/buckets-tagging-enable-abac.html),
[object annotations](https://docs.aws.amazon.com/AmazonS3/latest/userguide/annotations-overview.html),
[bucket default storage class](https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-default-storage-class.html),
[object encryption updates](https://docs.aws.amazon.com/AmazonS3/latest/API/API_UpdateObjectEncryption.html),
[Object Lambda response](https://docs.aws.amazon.com/AmazonS3/latest/API/API_WriteGetObjectResponse.html)).

The API reference documents an IDrive e2 S3-compatible subset. The skips above
are explicitly configured for this run. See the [IDrive e2 S3-Compatible API reference](https://www.idrive.com/s3-storage-e2/s3-compatible-api).

## Action coverage in this repository

| API action group | Actions | Automated coverage |
| --- | --- | --- |
| Bucket lifecycle | CreateBucket, DeleteBucket, HeadBucket, GetBucketLocation, ListBuckets | `test_suite.py`; `core_api_boundary_matrix.py` checks 63-character creation, invalid lengths, duplicate/missing buckets, list visibility, and `MaxBuckets` values 0, 1, 10,000, and 10,001. |
| Bucket versioning | GetBucketVersioning, PutBucketVersioning, ListObjectVersions | `test_suite.py`; boundary matrix checks Disabled/Enabled/Suspended transitions and malformed state. |
| Bucket access control | Put/GetBucketAcl, Put/Get/DeletePublicAccessBlock, Put/Get/DeleteBucketPolicy | Bucket/object ACL actions are skipped by the configured provider skip list. Public-access-block and policy checks remain active in `test_suite.py` and the boundary matrix. |
| Bucket tagging | Put/Get/DeleteBucketTagging | `test_suite.py`; boundary matrix checks 50 tags, 51 tags, 128/129-character keys, 256/257-character values, and state after rejected input. |
| Bucket CORS | Put/Get/DeleteBucketCors | `test_suite.py`; boundary matrix checks 100 rules, 101 rules, invalid method, and removal. |
| Bucket encryption and lifecycle | Put/Get/DeleteBucketEncryption, legacy Get/PutBucketLifecycle, Get/PutBucketLifecycleConfiguration, DeleteBucketLifecycle | `test_suite.py` and the core matrix enable default AES256 before object cases, check inherited encryption, and cover invalid algorithms/removal. Lifecycle boundaries include 1,000/1,001 rules and invalid zero-day expiration. |
| Notifications, website, logging | Put/GetBucketNotificationConfiguration, Put/Get/DeleteBucketWebsite, Put/GetBucketLogging | `core_api_boundary_matrix.py` checks empty notification state, invalid destination, website round trip/validation/removal, and disabled logging/invalid target. |
| Object data | PutObject, GetObject, HeadObject, CopyObject, DeleteObject, DeleteObjects, GetObjectAttributes, GetObjectTorrent, RestoreObject | `test_suite.py`; the core matrix runs object actions with bucket-default AES256, verifies inherited encryption on writes/copies, checks encrypted delete paths, and exercises encrypted version reads/delete markers. It also checks zero/one-byte objects, 1,024/1,025-byte keys, missing source/object, object attributes, torrent retrieval, standard-tier restore rejection, and 1/1,000/1,001-key delete requests. |
| Object listing | ListObjects (v1), ListObjectsV2, ListObjectVersions | `test_suite.py`; boundary matrix checks MaxKeys values 1, 1,000, and 1,001, plus version-list pagination input. |
| Object ACL and tags | Put/GetObjectAcl, Put/Get/DeleteObjectTagging | Object ACL actions are skipped by the configured provider skip list. Object tagging checks remain active in `test_suite.py` and the boundary matrix. |
| Object Lock | GetObjectLockConfiguration, PutObjectLockConfiguration, Get/PutObjectRetention, Get/PutObjectLegalHold | `test_suite.py` runs basic retention/legal-hold calls on its encrypted Object Lock bucket. The deep matrix covers GOVERNANCE and COMPLIANCE extension/reduction and enforcement; run it with `--all --object-lock-bucket BUCKET` to test an existing encrypted lock bucket. COMPLIANCE versions can remain until expiry. |
| Multipart uploads | CreateMultipartUpload, UploadPart, UploadPartCopy, GetPart, ListParts, ListMultipartUploads, CompleteMultipartUpload, AbortMultipartUpload | `multipart_api_matrix.py` covers success, failure, part-size/number boundaries, pagination, abort, and optional races. Its disposable bucket uses default AES256 and completed objects are checked for inherited encryption. `core_api_boundary_matrix.py` checks GetPart content, part-number validation, and invalid ranges. |
| Conditional object requests | Conditional PUT/GET/COPY, presigned conditional PUT | `test_suite.py`, `presigned_conditional_tests.py`, `multi_endpoint_presigned_tests.py`, and `verify_e2_conditionals.py`. `test_suite.py` now runs these operations on its default-encrypted, versioned bucket. The core matrix also checks matching/stale `If-Match` and absent/existing `If-None-Match: *` with AES256 enabled. |
| Select | SelectObjectContent | `core_api_boundary_matrix.py` checks CSV query results, invalid SQL, and missing keys. |
| Authentication/session | STS GetSessionToken plus S3 PUT/GET | `sts_restart_validation.py`; prepare/verify are separate because the restart is manual. |

## In-scope SDK action checklist

The names below are the exact 97 generic operations in the selected
Botocore S3 model: 83 in scope and 14 configured provider skips.
`api_sdk_coverage_audit.py` checks the in-scope actions for direct API calls
and reports skipped actions separately.

### Bucket operations

- Core: `CreateBucket`, `DeleteBucket`, `HeadBucket`, `GetBucketLocation`, `ListBuckets`
- ACL and public access: `GetBucketAcl`, `PutBucketAcl` (provider skips); `GetPublicAccessBlock`, `PutPublicAccessBlock`, `DeletePublicAccessBlock`
- Tagging and CORS: `GetBucketTagging`, `PutBucketTagging`, `DeleteBucketTagging`, `GetBucketCors`, `PutBucketCors`, `DeleteBucketCors`
- Versioning and ownership: `GetBucketVersioning`, `PutBucketVersioning`, `GetBucketOwnershipControls`, `PutBucketOwnershipControls`, `DeleteBucketOwnershipControls`
- Acceleration and requester payment: `GetBucketAccelerateConfiguration`, `PutBucketAccelerateConfiguration` (provider skips); `GetBucketRequestPayment`, `PutBucketRequestPayment`
- Policies: `GetBucketPolicy`, `PutBucketPolicy`, `DeleteBucketPolicy`, `GetBucketPolicyStatus`
- Encryption: `GetBucketEncryption`, `PutBucketEncryption`, `DeleteBucketEncryption`
- Lifecycle: `GetBucketLifecycle`, `PutBucketLifecycle`, `DeleteBucketLifecycle`, `GetBucketLifecycleConfiguration`, `PutBucketLifecycleConfiguration`
- Analytics: `GetBucketAnalyticsConfiguration`, `PutBucketAnalyticsConfiguration`, `DeleteBucketAnalyticsConfiguration`, `ListBucketAnalyticsConfigurations` (provider skips)
- Intelligent-Tiering: `GetBucketIntelligentTieringConfiguration`, `PutBucketIntelligentTieringConfiguration`, `DeleteBucketIntelligentTieringConfiguration`, `ListBucketIntelligentTieringConfigurations`
- Inventory: `GetBucketInventoryConfiguration`, `PutBucketInventoryConfiguration`, `DeleteBucketInventoryConfiguration`, `ListBucketInventoryConfigurations`
- Metrics and replication: `GetBucketMetricsConfiguration`, `PutBucketMetricsConfiguration`, `DeleteBucketMetricsConfiguration`, `ListBucketMetricsConfigurations` (provider skips); `GetBucketReplication`, `PutBucketReplication`, `DeleteBucketReplication`
- Notifications, logging, and website: `GetBucketNotification`, `PutBucketNotification`, `GetBucketNotificationConfiguration`, `PutBucketNotificationConfiguration`, `GetBucketLogging`, `PutBucketLogging`, `GetBucketWebsite`, `PutBucketWebsite`, `DeleteBucketWebsite`

### Object and multipart operations

- Core data and listing: `PutObject`, `GetObject`, `HeadObject`, `CopyObject`, `DeleteObject`, `DeleteObjects`, `ListObjects`, `ListObjectsV2`, `ListObjectVersions`
- ACL, tags, and attributes: `GetObjectAcl`, `PutObjectAcl` (provider skips); `GetObjectTagging`, `PutObjectTagging`, `DeleteObjectTagging`, `GetObjectAttributes`, `GetObjectTorrent`
- Object Lock: `GetObjectLockConfiguration`, `PutObjectLockConfiguration`, `GetObjectRetention`, `PutObjectRetention`, `GetObjectLegalHold`, `PutObjectLegalHold`
- Archive and query: `RestoreObject`, `SelectObjectContent`
- Multipart: `CreateMultipartUpload`, `UploadPart`, `UploadPartCopy`, `GetPart`, `ListParts`, `ListMultipartUploads`, `CompleteMultipartUpload`, `AbortMultipartUpload`

The source audit confirms direct calls, while the core runner checks each
in-scope method's unknown-field rejection and Botocore-modeled scalar limits.
The live suites add positive cases, service-level negative cases, and known S3
limits by operation family. Upper limits that Botocore does not enforce locally
are sent to the endpoint where a safe boundary request is available. Some
positive paths need outside resources; runtime skips are reported for valid
replication (needs `replication_role_arn`), active notification delivery
(needs a destination ARN and its permissions), enabled access logging (needs a
target bucket), and successful archive restore (needs an archived fixture and
may incur retrieval charges). This defines the tested boundary set; it does not
enumerate every possible combination of every optional parameter.

## Boundary values covered by the new runner

`core_api_boundary_matrix.py` creates one unique 63-character bucket and
removes it after the run. It checks API success or a 4xx rejection for negative
cases, and checks resulting state after limit failures. Its bounded limits are:

- Bucket names: 2, 63, and 64 characters. A 3-character bucket is not created
  because bucket names share a global namespace and cannot be safely reserved
  for a test.
- Object keys: exactly 1,024 UTF-8 bytes and 1,025 bytes, using both ASCII and
  multibyte UTF-8 values.
- Bucket tags: 50 and 51 tags; key length 128/129; value length 256/257.
- Object tags: 10 and 11 tags; key length 128/129; value length 256/257.
- CORS rules: 100 and 101.
- Lifecycle rules: 1,000 and 1,001.
- List limits: 0, 1, 1,000, and 1,001 for v1, v2, and version listings.
- Bucket listing: `MaxBuckets` values 0, 1, 10,000, and 10,001. The valid
  range is 1–10,000 ([AWS API reference](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListBuckets.html)).
- DeleteObjects request sizes: 0, 1, 1,000, and 1,001. The 1,000/1,001-key
  boundary requests name generated nonexistent objects.
- Object payloads: 0 and 1 byte. The 5 GB single-PUT and 48.8 TiB multipart
  object ceilings are not exercised by data transfer; multipart part-size and
  part-number limits are tested in the dedicated multipart matrix.
- GetPart: exact uploaded ranges for part numbers 1 and 10,000, rejects 0 and
  10,001, and a range extending past the part. AWS documents this operation for general-
  purpose multipart uploads initiated after November 29, 2026.

## Running the suites

```bash
python main.py --all
python main.py --all --object-lock-bucket YOUR_ENCRYPTED_LOCK_BUCKET
python multipart_api_matrix.py --provider e2
python list_multipart_uploads_compatibility_probe.py --provider e2
python presigned_conditional_tests.py
python api_sdk_coverage_audit.py
```

`python main.py --all` writes a self-contained HTML report to
`reports/s3_api_test_report.html`; pass `--report PATH` to choose another file.
The deep Object Lock matrix needs an explicitly selected encrypted bucket and
can leave protected COMPLIANCE versions until expiry. The SDK audit's provider skip set is intentionally empty;
add the provider's unsupported actions there when that list is supplied. A
source call is only an inventory check. The scenario matrix still needs deeper
positive, negative, and field-boundary assertions for some operations.
