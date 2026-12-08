# S3 API Automation Test Suite

A comprehensive automation test suite for S3 API operations covering both bucket-level and object-level operations.

## Features

- Run all tests at once or individual tests
- **97 generic S3 SDK actions** tracked: 80 in scope and 17 configured provider skips for ACL/public-access controls, transfer acceleration, Analytics, and Metrics
- Real-time test execution status
- Detailed error reporting and summary

## Bucket Level Operations

| Operation | Tests |
|-----------|-------|
| **Basic** | CreateBucket, DeleteBucket, HeadBucket, GetBucketLocation |
| **Access Control** | PutBucketAcl, GetBucketAcl, PutPublicAccessBlock, GetPublicAccessBlock (provider skips) |
| **Tagging** | PutBucketTagging, GetBucketTagging, DeleteBucketTagging |
| **CORS** | PutBucketCors, GetBucketCors, DeleteBucketCors |
| **Versioning** | EnableBucketVersioning, GetBucketVersioning, SuspendBucketVersioning |

## Object Level Operations

| Operation | Tests |
|-----------|-------|
| **Basic** | PutObject, GetObject, HeadObject, DeleteObject, DeleteObjects |
| **Copy** | CopyObject |
| **Listing** | ListObjects, ListObjectVersions |
| **Access Control** | PutObjectAcl, GetObjectAcl |
| **Tagging** | PutObjectTagging, GetObjectTagging, DeleteObjectTagging |
| **Multipart Upload** | InitiateMultipartUpload, ListMultipartUploads |

## Setup

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

2. Update `credentials.json` with your AWS credentials:
   ```json
   {
     "access_key": "YOUR_ACCESS_KEY",
     "secret_key": "YOUR_SECRET_KEY",
     "region": "us-east-1",
     "endpoint_url": "https://s3.amazonaws.com"
   }
   ```

## Usage

### Validate SigV4 Clock-Skew Enforcement

Send read-only, SigV4-signed `ListBuckets` requests with timestamps 1 minute
and 16 minutes 05 seconds behind UTC:

```bash
python sigv4_clock_skew_validation.py --provider e2
```

The probe expects HTTP 200 within the 15-minute window and HTTP 403 with
`RequestTimeTooSkewed` beyond it. It reports response status and error code
without printing the bucket listing. To test another endpoint, pass
`--endpoint-url URL --region SIGNING_REGION`.

### Validate Multipart Part Numbers

Test valid `UploadPart` part numbers `1`, `1000`, and `1001` (the S3 range is
1–10,000), and invalid values `0`, `-1`, `-100`, `a`, and `b`. The probe sends
raw signed requests for each value. By default it creates a temporary bucket,
aborts the multipart upload, and deletes the bucket; use `--bucket` to select
an existing test bucket instead:

```bash
python multipart_part_number_zero_probe.py --provider e2
python multipart_part_number_zero_probe.py --provider aws
python multipart_part_number_zero_probe.py --provider edgedrive
python multipart_part_number_zero_probe.py --provider x2 --bucket BUCKET
```

### Validate ListMultipartUploads Pagination

Create two multipart uploads for one key, request one result, then follow the
returned `NextKeyMarker` and `NextUploadIdMarker`. The probe prints JSON for
both pages and aborts the test uploads. By default it uses the `e2` provider
settings in `credentials.json` and creates and removes a temporary bucket:

```bash
python list_multipart_uploads_pagination_probe.py
python list_multipart_uploads_pagination_probe.py --provider x2 --bucket BUCKET
```

For an existing test bucket, pass `--bucket BUCKET`; the probe then filters the
listing to its unique test key. Use `--provider` or `--credentials-file` to
select other configured credentials, or `--profile` to use AWS profile
credentials. The endpoint and signing region can be changed with
`--endpoint-url` and `--region`. If needed, pass a trusted PEM bundle with
`--ca-bundle`. Exit code 0 means both pages passed; 1 means a
request or assertion failed; 2 means configuration or client setup failed.

To compare key-marker-only, upload-id-marker-only, same-key ordering, default
and over-limit `MaxUploads` values, and `MaxUploads=0` on AWS, E2, EdgeDrive,
and X2, run:

```bash
python list_multipart_uploads_compatibility_probe.py --provider aws
python list_multipart_uploads_compatibility_probe.py --provider e2
python list_multipart_uploads_compatibility_probe.py --provider edgedrive
python list_multipart_uploads_compatibility_probe.py --provider x2 --bucket BUCKET
```

The comparison probe creates five same-key uploads and one later-key upload,
prints response summaries without credentials, and aborts all uploads. By
default it creates and deletes a temporary bucket; `--bucket` instead uses an
existing empty test bucket and leaves it in place. A successful exit means
the probes and cleanup ran; compare the response records to identify API
differences.

### Run the Core Multipart API Matrix

```bash
python multipart_api_matrix.py --provider edgedrive
python multipart_api_matrix.py --provider edgedrive --races
python multipart_api_matrix.py --provider x2 --bucket BUCKET --races
```

The script creates and deletes a unique temporary bucket by default. With
`--bucket`, it requires an existing empty bucket, removes test uploads and
objects, and leaves that bucket in place. It reports per-case JSON and exits
nonzero for failed expectations or cleanup errors.
Coverage (core S3 multipart APIs):

| API | Positive and edge cases | Negative cases |
|-----|-------------------------|----------------|
| CreateMultipartUpload | Initiate uploads; single-part and two-part objects | Missing bucket |
| UploadPart | Small and 5 MiB parts; out-of-order upload and part replacement; numbers 1, 1000, 10000 | Numbers 0, -1, -100, 10001, a, b; after abort |
| UploadPartCopy | Copy small source as a single part | Missing source |
| ListParts | Empty and populated lists; two-page listing with `MaxParts=1`, `NextPartNumberMarker`, sizes and ETags | After abort (including uploaded parts) |
| ListMultipartUploads | Active upload and removal after abort; two same-key uploads paginated with `MaxUploads=1`, `NextKeyMarker`, and `NextUploadIdMarker` | Second page must return the other upload, not `NoSuchUpload` |
| CompleteMultipartUpload | One-byte and empty single-part objects; 5 MiB non-final + one-byte last; copy and replacement; read-back and part-number GET | Wrong ETag, wrong part order, undersized non-final part, no parts, missing part, duplicate part number, missing upload |
| AbortMultipartUpload | Abort empty or uploaded-part sessions (HTTP 204); confirm parts and active upload disappear, no object is created, an existing object survives an aborted overwrite, and another upload ID for the same key remains usable | Missing upload returns `NoSuchUpload`; stale ID cannot upload or complete; repeated abort and abort after completion can return HTTP 204 or `404 NoSuchUpload` without affecting objects |

The generated bucket uses inherited AES256 encryption. This is a bounded
functional matrix, not a 10,000-part load test or coverage of SSE-C/SSE-KMS,
checksums, versioned multipart uploads, or directory-bucket features.
With `--races`, two requests are dispatched concurrently: abort vs upload
part, and abort vs complete. Either valid ordering may win; the tests check
the final object and upload state rather than relying on a particular winner.
These are single-attempt, bounded checks, not a concurrency stress test.

### Run Core API Negative and Boundary Cases

The boundary matrix uses its own randomly named disposable bucket. It checks
valid and invalid bucket names, missing resources, zero/one-byte objects, the
1,024-byte object-key limit, bucket/object tag-count and tag-length limits,
100-rule CORS and 1,000-rule lifecycle limits, list limits, 1,000-key bulk
deletes, ACL/policy/encryption validation, and cleanup of versions and
multipart uploads. It enables default AES256 before the object cases, verifies
encryption inheritance, conditional PUT success/failure, and version reads
plus delete markers on that bucket. The multipart matrix run by `--all` also
enables AES256 on its own disposable bucket:

```bash
python main.py --api-matrix
```

`python main.py --all` runs the functional suite, this matrix, and the dedicated
multipart matrix in sequence.
It writes a standalone HTML report to `reports/s3_api_test_report.html` with
case-level pass/fail/skip details, SDK inventory references, and run totals.
Choose another path with `--report PATH`.

To include the deeper GOVERNANCE and COMPLIANCE retention matrix, provide an
existing encrypted Object Lock bucket:

```bash
python main.py --all --object-lock-bucket YOUR_ENCRYPTED_LOCK_BUCKET
```

The report records protected COMPLIANCE versions that remain until their
retention dates expire. The selected bucket must have Object Lock and versioning
enabled, no default retention rule, and default encryption configured.
The [API coverage map](API_COVERAGE_MATRIX.md) uses the installed AWS SDK S3
model as the baseline, lists the AWS-only exclusions, and documents the known
boundary cases. Run `python api_sdk_coverage_audit.py` to detect SDK actions
that have no call in test source; this audit is static and does not contact S3.
The runtime matrix checks modeled parameter boundaries, sends an invalid
request field through every in-scope SDK method to verify client-side
rejection, then runs service-level cases.
The configured provider skip list excludes bucket/object ACL, public-access
block, transfer acceleration, Analytics, and Metrics configuration actions.
These appear as skipped cases in runtime reports; the SDK audit keeps them
visible as provider skips.
The three-character minimum bucket name is not created because bucket names
use a shared global namespace. The 5 GB single-PUT and 48.8 TiB multipart
object-size ceilings require impractical data transfers for this bounded
matrix; multipart part-size/count limits are covered by the dedicated matrix
above.

### Validate an STS Token Across a Tenant Restart

Use an existing bucket. The prepare phase requests one 15-minute token and
performs PUT/GET with it:

```bash
python sts_restart_validation.py prepare --provider e2 --bucket YOUR_BUCKET
```

Manually restart the tenant, then reuse the exact token saved by the prepare
phase (do not run prepare again):

```bash
python sts_restart_validation.py verify
```

For a separate STS service URL, add `--sts-endpoint-url URL` to the prepare
command. The temporary token is stored in `sts_restart_state.json`; delete it
after the test.

### Validate Access-Key Delete Restrictions

Create a temporary versioned bucket and run the access-key matrix there:

```bash
python access_key_delete_flags_test.py --create-bucket
```

To repeat the delete checks through AWS CLI as well (AWS CLI must be on `PATH`),
add `--aws-cli`:

```bash
python access_key_delete_flags_test.py --create-bucket --aws-cli
```

The CLI checks use the same temporary access keys as the boto3 checks. boto3
creates the test objects and verifies their state; AWS CLI issues the
`DeleteObject` and version-targeted `DeleteObject` requests.

To omit the bucket restriction from the four test-key creation requests, add
`--unscoped-keys`. These keys may apply across the account's buckets and are
removed during cleanup:

```bash
python access_key_delete_flags_test.py --create-bucket --aws-cli --unscoped-keys
```

Set `S3API_RESELLER_API_TOKEN` in the environment before running the script.
It creates
keys for all four combinations of `disable_delete_object` and
`disable_delete_version`, scoped to the selected bucket by default. It checks
`DeleteObject` and `DeleteObjectVersion` independently, then removes the test
objects, bucket, and keys. To use an existing versioned bucket instead, pass
`--bucket YOUR_VERSIONED_TEST_BUCKET`. The email, storage DN,
region, and key-name prefix can be overridden with `--email`, `--storage-dn`,
`--region`, and `--key-name`. Defaults use `s3.us-midwest-1.idrivee2.com` with
the `us-midwest-1` signing region.

### Run the Object Lock Enforcement Matrix

The runner auto-discovers an accessible bucket with Object Lock and versioning
enabled and no default retention rule:

```bash
python object_lock_matrix_test.py --provider e2
```

Pass `--bucket BUCKET_NAME` to select a specific eligible bucket.

The matrix covers GOVERNANCE and COMPLIANCE retention extension, reduction,
mode changes, version deletion, version-targeted raw PUT requests, legal hold,
combined protections, new-version behavior, and delete markers. To verify that
the bypass header is rejected without `s3:BypassGovernanceRetention`, configure
a second provider entry using restricted credentials and run:

```bash
python object_lock_matrix_test.py --provider e2 --restricted-provider e2_restricted --bucket YOUR_LOCK_BUCKET
```

To run these retention cases on encrypted object versions directly, choose an
eligible Object Lock bucket that already has default encryption configured and
add `--require-default-encryption`. The runner verifies the setting and
resulting object versions without changing the bucket configuration:

```bash
python object_lock_matrix_test.py --provider e2 --bucket YOUR_ENCRYPTED_LOCK_BUCKET --require-default-encryption
```

Each case uses a unique key. GOVERNANCE and legal-hold versions are cleaned up
when possible. COMPLIANCE versions remain until their retention expires. The
default base interval is five minutes, some cases retain for up to 15 minutes,
and the runner prints every remaining key and version ID.

### Run All Tests
```bash
python main.py --all
```

### Run Specific Test
```bash
# Bucket operations
python main.py --test create_bucket
python main.py --test delete_bucket_with_objects
python main.py --test delete_object_lock_bucket_with_objects
python main.py --test put_bucket_tagging
python main.py --test enable_bucket_versioning
python main.py --test put_public_access_block

# Object operations
python main.py --test put_object
python main.py --test copy_object
python main.py --test put_object_tagging
python main.py --test initiate_multipart_upload
```

### View Help
```bash
python main.py --help
```

## All Available Tests

### Bucket Level Tests
- `create_bucket` - Create a new bucket
- `delete_bucket` - Delete a bucket
- `delete_bucket_with_objects` - Verify deleting a non-empty bucket fails
- `delete_object_lock_bucket_with_objects` - Verify deleting a non-empty Object Lock bucket fails
- `head_bucket` - Check bucket existence
- `get_bucket_location` - Get bucket region
- `put_bucket_acl` - Set bucket ACL
- `get_bucket_acl` - Get bucket ACL
- `put_bucket_tagging` - Add tags to bucket
- `get_bucket_tagging` - Retrieve bucket tags
- `delete_bucket_tagging` - Remove bucket tags
- `put_bucket_cors` - Configure CORS
- `get_bucket_cors` - Get CORS configuration
- `delete_bucket_cors` - Delete CORS configuration
- `enable_bucket_versioning` - Enable bucket versioning
- `get_bucket_versioning` - Get versioning status
- `suspend_bucket_versioning` - Suspend versioning
- `put_public_access_block` - Block public access
- `get_public_access_block` - Get public access block config

### Object Level Tests
- `put_object` - Upload an object
- `get_object` - Download an object
- `head_object` - Check object metadata
- `copy_object` - Copy an object
- `delete_object` - Delete an object
- `delete_objects` - Delete multiple objects
- `list_objects` - List bucket objects
- `list_object_versions` - List object versions
- `put_object_acl` - Set object ACL
- `get_object_acl` - Get object ACL
- `put_object_tagging` - Add tags to object
- `get_object_tagging` - Retrieve object tags
- `delete_object_tagging` - Remove object tags
- `initiate_multipart_upload` - Start multipart upload
- `list_multipart_uploads` - List ongoing uploads

## Test Flow - All Tests

1. **Setup** - Create test bucket and files
2. **Bucket Tests**
   - HeadBucket, GetLocation
   - ACL operations
   - Tagging operations
   - CORS operations
   - Public access block
   - Versioning operations
3. **Object Tests**
   - Put, Get, Head
   - Copy object
   - Object tagging and ACL
   - Multipart upload and listing
   - Version listing
4. **Cleanup** - Delete test resources

## Output Example

```
============================================================
Running S3 API Automation Test Suite - ALL TESTS
============================================================
✓ Setup complete - Test files created

[TEST] Creating bucket...
✓ create_bucket: Bucket test-bucket-xxxxx created successfully

[TEST] Checking bucket existence...
✓ head_bucket: Bucket test-bucket-xxxxx exists and is accessible

[TEST] Adding bucket tags...
✓ put_bucket_tagging: Tags added to bucket test-bucket-xxxxx

... more tests ...

============================================================
TEST SUMMARY
============================================================
Total Tests: 32
Passed: 32
Failed: 0
============================================================
```

## File Structure

```
s3api_automation/
├── credentials.json      # AWS credentials (update with your values)
├── config.py            # Configuration management
├── s3_operations.py     # S3 API operations (30+ methods)
├── test_suite.py        # Test cases (30+ tests)
├── main.py              # CLI entry point
├── requirements.txt     # Python dependencies
└── README.md            # This file
```

## Configuration

### Environment Support
- **AWS S3**: `"endpoint_url": "https://s3.amazonaws.com"`
- **S3-Compatible (MinIO, etc.)**: Update endpoint URL accordingly

### Regions
Update the `region` in credentials.json:
- `us-east-1`, `us-west-2`, `eu-west-1`, etc.

## Notes

- Test bucket names are randomly generated to avoid conflicts
- Test files are created temporarily during execution
- Credentials should never be committed to version control
- Some operations depend on prerequisites (bucket must exist, etc.)
- The test suite handles dependencies automatically

## Requirements

- Python 3.6+
- boto3 >= 1.26
- botocore >= 1.29
- AWS credentials with S3 permissions
