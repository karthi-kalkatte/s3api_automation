"""Bounded live API and request-limit checks for the core S3 surface.

All mutations are scoped to a randomly named, disposable bucket. The runner
prints one result per assertion and removes object versions and subresources
before deleting its bucket.
"""
import sys
import uuid

import boto3
from botocore.exceptions import ClientError, ParamValidationError
from botocore.validate import ParamValidator

from api_sdk_coverage_audit import (
    AWS_SPECIFIC_OPERATIONS,
    PROVIDER_SKIP_OPERATIONS,
    _snake_case,
)
from config import S3Config


class ApiEventError(Exception):
    """An error returned inside an S3 event stream rather than as HTTP 4xx."""


class CoreApiBoundaryMatrix:
    """Exercise core bucket/object actions and their documented boundaries."""

    def __init__(self, config=None):
        self.config = config or S3Config()
        self.client = boto3.client(
            's3',
            aws_access_key_id=self.config.access_key,
            aws_secret_access_key=self.config.secret_key,
            region_name=self.config.region,
            endpoint_url=(
                self.config.endpoint_url
                if self.config.endpoint_url != 'https://s3.amazonaws.com'
                else None
            ),
        )
        # A unique 63-character name exercises the upper bucket-name boundary.
        self.bucket = f"q{uuid.uuid4().hex}{'x' * 30}"
        self.destination_bucket = f"r{uuid.uuid4().hex}{'y' * 30}"
        self.created = False
        self.destination_created = False
        self.results = []
        self.test_keys = set()
        self.analytics_id = 'api-matrix-analytics'
        self.tiering_id = 'api-matrix-tiering'
        self.inventory_id = 'api-matrix-inventory'
        self.metrics_id = 'api-matrix-metrics'
        self.get_part_upload_id = None

    def _record(self, name, action, expect_error=False, check=None):
        """Run one assertion and record whether the API matched expectations."""
        try:
            response = action()
            if expect_error is True:
                result = {
                    'status': 'error',
                    'message': 'Expected a client-side or service-side 4xx response, got success',
                }
            else:
                if check is not None:
                    check(response)
                result = {'status': 'success', 'message': 'Expected response received'}
        except ParamValidationError as exc:
            if expect_error is True or expect_error == 'either':
                result = {'status': 'success', 'message': f'Input rejected by SDK validation: {exc}'}
            else:
                result = {'status': 'error', 'message': f'Unexpected SDK validation error: {exc}'}
        except ApiEventError as exc:
            if expect_error:
                result = {'status': 'success', 'message': f'Expected event-stream rejection: {exc}'}
            else:
                result = {'status': 'error', 'message': f'Unexpected event-stream rejection: {exc}'}
        except ClientError as exc:
            metadata = exc.response.get('ResponseMetadata', {})
            status_code = metadata.get('HTTPStatusCode', 0)
            code = exc.response.get('Error', {}).get('Code', 'Unknown')
            message = exc.response.get('Error', {}).get('Message', str(exc))
            if (expect_error is True or expect_error == 'either') and 400 <= status_code < 500:
                result = {
                    'status': 'success',
                    'message': f'Expected rejection: HTTP {status_code} {code}: {message}',
                }
            else:
                result = {
                    'status': 'error',
                    'message': f'HTTP {status_code} {code}: {message}',
                }
        except Exception as exc:  # Keep running so the report covers every case.
            result = {'status': 'error', 'message': f'{type(exc).__name__}: {exc}'}

        self.results.append({'case': name, **result})
        mark = '✓' if result['status'] == 'success' else '✗'
        print(f"{mark} {name}: {result['message']}")
        return result['status'] == 'success'

    def _record_skip(self, name, reason):
        """Record a prerequisite-based skip explicitly in the run summary."""
        result = {'status': 'skip', 'message': reason}
        self.results.append({'case': name, **result})
        print(f'↷ {name}: SKIPPED: {reason}')

    def _record_provider_aware(self, name, operations, action, **kwargs):
        """Skip a live case when any of its actions are excluded for this run."""
        skipped = sorted(set(operations) & PROVIDER_SKIP_OPERATIONS)
        if skipped:
            self._record_skip(
                name,
                'Excluded from live checks by the configured provider skip list: '
                + ', '.join(skipped),
            )
            return False
        return self._record(name, action, **kwargs)

    def _record_sdk_schema_negatives(self):
        """Check an invalid parameter is rejected for every in-scope action."""
        operations = self.client.meta.service_model.operation_names
        for operation in operations:
            if operation in AWS_SPECIFIC_OPERATIONS:
                continue
            if operation in PROVIDER_SKIP_OPERATIONS:
                self._record_skip(
                    f'{operation}: invalid SDK parameter',
                    'Listed as unsupported by this provider.',
                )
                continue
            method = getattr(self.client, _snake_case(operation))
            self._record(
                f'{operation}: unknown parameter rejected by SDK',
                lambda method=method: method(__sdk_invalid_parameter__='invalid'),
                expect_error='either',
            )

    def _record_sdk_model_boundaries(self):
        """Check modeled min/max edges for constrained scalar API inputs."""
        validator = ParamValidator()
        service_model = self.client.meta.service_model

        def walk(shape, path, stack):
            if shape is None or id(shape) in stack:
                return
            metadata = shape.metadata
            if 'min' in metadata or 'max' in metadata:
                yield path, shape
            nested_stack = stack | {id(shape)}
            if shape.type_name == 'structure':
                for member_name, member_shape in shape.members.items():
                    yield from walk(member_shape, f'{path}.{member_name}', nested_stack)
            elif shape.type_name == 'list':
                yield from walk(shape.member, f'{path}[]', nested_stack)
            elif shape.type_name == 'map':
                yield from walk(shape.key, f'{path}.<key>', nested_stack)
                yield from walk(shape.value, f'{path}.<value>', nested_stack)

        def value_at(shape, bound):
            if shape.type_name == 'string':
                return 'x' * max(int(bound), 0)
            if shape.type_name in ('integer', 'long', 'float', 'double'):
                return bound
            if shape.type_name == 'blob':
                return b'x' * max(int(bound), 0)
            return None

        def check(name, shape, value, should_be_valid):
            report = validator.validate(value, shape)
            is_valid = not report.has_errors()
            matched = is_valid == should_be_valid
            status = 'success' if matched else 'error'
            detail = 'accepted at boundary' if is_valid else 'rejected outside boundary'
            message = detail if matched else f'Unexpected model validation result: {report.generate_report()}'
            self.results.append({'case': name, 'status': status, 'message': message})
            mark = '✓' if matched else '✗'
            print(f'{mark} {name}: {message}')

        for operation in service_model.operation_names:
            if operation in AWS_SPECIFIC_OPERATIONS or operation in PROVIDER_SKIP_OPERATIONS:
                continue
            operation_model = service_model.operation_model(operation)
            for path, shape in walk(operation_model.input_shape, operation, set()):
                if shape.type_name not in (
                    'string', 'integer', 'long', 'float', 'double', 'blob'
                ):
                    continue
                metadata = shape.metadata
                for edge in ('min', 'max'):
                    if edge not in metadata:
                        continue
                    bound = metadata[edge]
                    label = 'minimum' if edge == 'min' else 'maximum'
                    check(
                        f'{path}: {label} boundary',
                        shape,
                        value_at(shape, bound),
                        should_be_valid=True,
                    )
                    # Botocore enforces modeled lower bounds locally, but it
                    # leaves upper bounds to the service. Live over-maximum
                    # cases are covered separately for the relevant APIs.
                    if edge != 'min' or (
                        bound == 0 and shape.type_name in ('string', 'blob')
                    ):
                        continue
                    outside = bound - 1
                    check(
                        f'{path}: one below minimum',
                        shape,
                        value_at(shape, outside),
                        should_be_valid=False,
                    )

    def _create_bucket(self, name):
        args = {'Bucket': name}
        if self.config.region != 'us-east-1':
            args['CreateBucketConfiguration'] = {'LocationConstraint': self.config.region}
        return self.client.create_bucket(**args)

    def _key(self, suffix):
        key = f'api-matrix/{suffix}-{uuid.uuid4().hex}'
        self.test_keys.add(key)
        return key

    def _put_tags(self, bucket, key, count):
        tags = [{'Key': 'k' * 128, 'Value': 'v' * 256}]
        tags.extend(
            {'Key': f'k{i:03d}', 'Value': f'v{i}'}
            for i in range(1, count)
        )
        return self.client.put_object_tagging(
            Bucket=bucket, Key=key, Tagging={'TagSet': tags}
        )

    def _cleanup(self):
        if not self.created:
            return

        # Remove stateful subresources first. These calls are idempotent on
        # common S3 implementations; cleanup continues after individual errors.
        cleanup_calls = [
            ('transfer acceleration', 'PutBucketAccelerateConfiguration', lambda: self.client.put_bucket_accelerate_configuration(
                Bucket=self.bucket, AccelerateConfiguration={'Status': 'Suspended'}
            )),
            ('bucket policy', None, lambda: self.client.delete_bucket_policy(Bucket=self.bucket)),
            ('CORS', None, lambda: self.client.delete_bucket_cors(Bucket=self.bucket)),
            ('lifecycle', None, lambda: self.client.delete_bucket_lifecycle(Bucket=self.bucket)),
            ('encryption', None, lambda: self.client.delete_bucket_encryption(Bucket=self.bucket)),
            ('public access block', 'DeletePublicAccessBlock', lambda: self.client.delete_public_access_block(Bucket=self.bucket)),
            ('bucket tagging', None, lambda: self.client.delete_bucket_tagging(Bucket=self.bucket)),
            ('website configuration', None, lambda: self.client.delete_bucket_website(Bucket=self.bucket)),
            ('notification configuration', None, lambda: self.client.put_bucket_notification_configuration(
                Bucket=self.bucket, NotificationConfiguration={}
            )),
            ('logging configuration', None, lambda: self.client.put_bucket_logging(
                Bucket=self.bucket, BucketLoggingStatus={}
            )),
            ('analytics configuration', 'DeleteBucketAnalyticsConfiguration', lambda: self.client.delete_bucket_analytics_configuration(
                Bucket=self.bucket, Id=self.analytics_id
            )),
            ('intelligent tiering configuration', None, lambda: self.client.delete_bucket_intelligent_tiering_configuration(
                Bucket=self.bucket, Id=self.tiering_id
            )),
            ('inventory configuration', None, lambda: self.client.delete_bucket_inventory_configuration(
                Bucket=self.bucket, Id=self.inventory_id
            )),
            ('metrics configuration', 'DeleteBucketMetricsConfiguration', lambda: self.client.delete_bucket_metrics_configuration(
                Bucket=self.bucket, Id=self.metrics_id
            )),
            ('replication configuration', None, lambda: self.client.delete_bucket_replication(
                Bucket=self.bucket
            )),
            ('ownership controls', None, lambda: self.client.delete_bucket_ownership_controls(
                Bucket=self.bucket
            )),
            ('request payment', None, lambda: self.client.put_bucket_request_payment(
                Bucket=self.bucket,
                RequestPaymentConfiguration={'Payer': 'BucketOwner'},
            )),
            ('legacy lifecycle configuration', None, lambda: self.client.delete_bucket_lifecycle(
                Bucket=self.bucket
            )),
        ]
        for label, operation, action in cleanup_calls:
            if operation in PROVIDER_SKIP_OPERATIONS:
                continue
            try:
                action()
            except Exception:
                pass

        # Abort all leftover multipart uploads, including any from a failed case.
        try:
            paginator = self.client.get_paginator('list_multipart_uploads')
            for page in paginator.paginate(Bucket=self.bucket):
                for upload in page.get('Uploads', []):
                    try:
                        self.client.abort_multipart_upload(
                            Bucket=self.bucket,
                            Key=upload['Key'],
                            UploadId=upload['UploadId'],
                        )
                    except Exception:
                        pass
        except Exception:
            pass

        # Delete exact test keys, then drain all versions/delete markers so the
        # bucket can be removed even after versioning was enabled.
        for key in self.test_keys:
            try:
                self.client.delete_object(Bucket=self.bucket, Key=key)
            except Exception:
                pass
        try:
            paginator = self.client.get_paginator('list_object_versions')
            for page in paginator.paginate(Bucket=self.bucket):
                entries = [
                    {'Key': item['Key'], 'VersionId': item['VersionId']}
                    for item in page.get('Versions', []) + page.get('DeleteMarkers', [])
                ]
                if entries:
                    self.client.delete_objects(
                        Bucket=self.bucket,
                        Delete={'Objects': entries, 'Quiet': True},
                    )
        except Exception:
            pass

        try:
            self.client.delete_bucket(Bucket=self.bucket)
            self.created = False
            print(f'✓ Cleanup: deleted disposable bucket {self.bucket}')
        except Exception as exc:
            self.results.append({
                'case': 'cleanup bucket',
                'status': 'error',
                'message': f'{type(exc).__name__}: {exc}',
            })
            print(f'✗ Cleanup: could not delete disposable bucket: {exc}')

        if self.destination_created:
            try:
                versions = self.client.list_object_versions(Bucket=self.destination_bucket)
                entries = [
                    {'Key': item['Key'], 'VersionId': item['VersionId']}
                    for item in versions.get('Versions', []) + versions.get('DeleteMarkers', [])
                ]
                if entries:
                    self.client.delete_objects(
                        Bucket=self.destination_bucket,
                        Delete={'Objects': entries, 'Quiet': True},
                    )
                self.client.delete_bucket(Bucket=self.destination_bucket)
                self.destination_created = False
                print(f'✓ Cleanup: deleted destination bucket {self.destination_bucket}')
            except Exception as exc:
                self.results.append({
                    'case': 'cleanup destination bucket',
                    'status': 'error',
                    'message': f'{type(exc).__name__}: {exc}',
                })
                print(f'✗ Cleanup: could not delete destination bucket: {exc}')

    def run(self):
        print(f'Running core S3 API boundary matrix against bucket {self.bucket}')
        if 'GetPart' not in self.client.meta.service_model.operation_names:
            print(
                'This matrix requires the current S3 SDK model with GetPart; '
                'install the pinned versions in requirements.txt.'
            )
            return 2
        try:
            self._record_sdk_schema_negatives()
            self._record_sdk_model_boundaries()
            created = self._record(
                'CreateBucket: unique 63-character name',
                lambda: self._create_bucket(self.bucket),
            )
            if not created:
                print('Bucket setup failed; remaining live cases were not run.')
                return 1
            self.created = True

            # Keep default SSE-S3 enabled while this runner exercises object
            # APIs, so the object and multipart cases also cover encrypted
            # bucket behavior.
            self._record(
                'Put/GetBucketEncryption: AES256 enabled for object API matrix',
                lambda: self._encryption_round_trip(),
            )

            destination_created = self._record(
                'CreateBucket: replication/inventory destination',
                lambda: self._create_bucket(self.destination_bucket),
            )
            self.destination_created = destination_created
            if destination_created:
                self._record(
                    'PutBucketVersioning: destination bucket enabled',
                    lambda: self.client.put_bucket_versioning(
                        Bucket=self.destination_bucket,
                        VersioningConfiguration={'Status': 'Enabled'},
                    ),
                )

            self._record(
                'CreateBucket: duplicate name is rejected',
                lambda: self._create_bucket(self.bucket),
                expect_error=True,
            )
            self._record(
                'CreateBucket: below minimum length is rejected',
                lambda: self._create_bucket('ab'),
                expect_error=True,
            )
            self._record(
                'CreateBucket: above maximum length is rejected',
                lambda: self._create_bucket('q' + uuid.uuid4().hex + 'x' * 31),
                expect_error=True,
            )
            self._record(
                'CreateBucket: uppercase name is rejected',
                lambda: self._create_bucket(f'Bad-{uuid.uuid4().hex}'),
                expect_error=True,
            )
            self._record(
                'CreateBucket: IP-address-shaped name is rejected',
                lambda: self._create_bucket('192.0.2.1'),
                expect_error=True,
            )
            self._record('HeadBucket: existing bucket', lambda: self.client.head_bucket(Bucket=self.bucket))
            missing_bucket = f'{self.bucket[:-1]}z'
            self._record(
                'HeadBucket: missing bucket is rejected',
                lambda: self.client.head_bucket(Bucket=missing_bucket),
                expect_error=True,
            )
            self._record(
                'GetBucketLocation: existing bucket',
                lambda: self.client.get_bucket_location(Bucket=self.bucket),
            )
            self._record(
                'GetBucketLocation: missing bucket is rejected',
                lambda: self.client.get_bucket_location(Bucket=missing_bucket),
                expect_error=True,
            )
            self._record(
                'ListBuckets: caller bucket is listed',
                lambda: self.client.list_buckets(),
                check=lambda response: self._assert_true(any(
                    item.get('Name') == self.bucket
                    for item in response.get('Buckets', [])
                )),
            )
            self._record(
                'ListBuckets: unknown request parameter rejected by SDK',
                lambda: self.client.list_buckets(UnknownParameter='invalid'),
                expect_error='either',
            )
            self._record(
                'ListBuckets: minimum MaxBuckets value 1',
                lambda: self._list_buckets_max_boundary(1),
            )
            self._record(
                'ListBuckets: maximum MaxBuckets value 10000',
                lambda: self._list_buckets_max_boundary(10000),
            )
            self._record(
                'ListBuckets: MaxBuckets below minimum rejected',
                lambda: self.client.list_buckets(MaxBuckets=0),
                expect_error='either',
            )
            self._record(
                'ListBuckets: MaxBuckets above maximum rejected',
                lambda: self.client.list_buckets(MaxBuckets=10001),
                expect_error=True,
            )

            self._record_provider_aware(
                'PutBucketAcl/GetBucketAcl: private ACL round trip',
                {'PutBucketAcl', 'GetBucketAcl'},
                lambda: self._bucket_acl_round_trip(),
            )
            self._record_provider_aware(
                'PutBucketAcl: invalid canned ACL is rejected',
                {'PutBucketAcl'},
                lambda: self.client.put_bucket_acl(Bucket=self.bucket, ACL='not-a-canned-acl'),
                expect_error=True,
            )

            # Bucket tagging maximum (50), one over maximum, and state retention.
            bucket_tags = [{'Key': 'b' * 128, 'Value': 'v' * 256}]
            bucket_tags.extend(
                {'Key': f'b{i:03d}', 'Value': 'v'}
                for i in range(1, 50)
            )
            self._record(
                'PutBucketTagging: maximum 50 tags',
                lambda: self.client.put_bucket_tagging(
                    Bucket=self.bucket, Tagging={'TagSet': bucket_tags}
                ),
            )
            self._record(
                'GetBucketTagging: maximum tag set round trip',
                lambda: self.client.get_bucket_tagging(Bucket=self.bucket),
                check=lambda response: self._assert_equal(len(response.get('TagSet', [])), 50),
            )
            self._record(
                'PutBucketTagging: 51 tags rejected',
                lambda: self.client.put_bucket_tagging(
                    Bucket=self.bucket,
                    Tagging={'TagSet': bucket_tags + [{'Key': 'overflow', 'Value': 'x'}]},
                ),
                expect_error=True,
            )
            self._record(
                'PutBucketTagging: 129-character key rejected',
                lambda: self.client.put_bucket_tagging(
                    Bucket=self.bucket,
                    Tagging={'TagSet': [{'Key': 'k' * 129, 'Value': 'v'}]},
                ),
                expect_error=True,
            )
            self._record(
                'PutBucketTagging: 257-character value rejected',
                lambda: self.client.put_bucket_tagging(
                    Bucket=self.bucket,
                    Tagging={'TagSet': [{'Key': 'k', 'Value': 'v' * 257}]},
                ),
                expect_error=True,
            )
            self._record(
                'GetBucketTagging: rejected write preserved 50 tags',
                lambda: self.client.get_bucket_tagging(Bucket=self.bucket),
                check=lambda response: self._assert_equal(len(response.get('TagSet', [])), 50),
            )
            self._record(
                'DeleteBucketTagging: tags removed',
                lambda: self.client.delete_bucket_tagging(Bucket=self.bucket),
            )
            self._record(
                'GetBucketTagging: no tag set is rejected',
                lambda: self.client.get_bucket_tagging(Bucket=self.bucket),
                expect_error=True,
            )

            # CORS rule count boundary and reset.
            cors_rule = {'AllowedMethods': ['GET'], 'AllowedOrigins': ['https://example.invalid']}
            cors_100 = [dict(cors_rule, ID=f'limit-{i:03d}') for i in range(100)]
            self._record(
                'PutBucketCors/GetBucketCors: maximum 100 rules',
                lambda: self._cors_round_trip(cors_100),
            )
            self._record(
                'PutBucketCors: 101 rules rejected',
                lambda: self.client.put_bucket_cors(
                    Bucket=self.bucket,
                    CORSConfiguration={'CORSRules': cors_100 + [dict(cors_rule, ID='overflow')]},
                ),
                expect_error=True,
            )
            self._record(
                'PutBucketCors: empty rule set rejected',
                lambda: self.client.put_bucket_cors(
                    Bucket=self.bucket, CORSConfiguration={'CORSRules': []}
                ),
                expect_error=True,
            )
            self._record(
                'PutBucketCors: invalid method rejected',
                lambda: self.client.put_bucket_cors(
                    Bucket=self.bucket,
                    CORSConfiguration={'CORSRules': [{
                        'AllowedMethods': ['FETCH'],
                        'AllowedOrigins': ['https://example.invalid'],
                    }]},
                ),
                expect_error=True,
            )
            self._record(
                'DeleteBucketCors: configuration removed',
                lambda: self.client.delete_bucket_cors(Bucket=self.bucket),
            )
            self._record(
                'GetBucketCors: deleted configuration is absent',
                lambda: self.client.get_bucket_cors(Bucket=self.bucket),
                expect_error=True,
            )

            # Versioning state transitions and invalid state.
            self._record(
                'GetBucketVersioning: initial state',
                lambda: self.client.get_bucket_versioning(Bucket=self.bucket),
            )
            self._record(
                'PutBucketVersioning: enable',
                lambda: self.client.put_bucket_versioning(
                    Bucket=self.bucket, VersioningConfiguration={'Status': 'Enabled'}
                ),
            )
            self._record(
                'GetBucketVersioning: Enabled state',
                lambda: self.client.get_bucket_versioning(Bucket=self.bucket),
                check=lambda response: self._assert_equal(response.get('Status'), 'Enabled'),
            )
            self._record(
                'PutBucketVersioning: invalid state rejected',
                lambda: self.client.put_bucket_versioning(
                    Bucket=self.bucket, VersioningConfiguration={'Status': 'Paused'}
                ),
                expect_error=True,
            )
            self._record(
                'PutBucketVersioning: suspend',
                lambda: self.client.put_bucket_versioning(
                    Bucket=self.bucket, VersioningConfiguration={'Status': 'Suspended'}
                ),
            )
            self._record(
                'GetBucketVersioning: Suspended state',
                lambda: self.client.get_bucket_versioning(Bucket=self.bucket),
                check=lambda response: self._assert_equal(response.get('Status'), 'Suspended'),
            )

            pab = {
                'BlockPublicAcls': True,
                'IgnorePublicAcls': True,
                'BlockPublicPolicy': True,
                'RestrictPublicBuckets': True,
            }
            self._record_provider_aware(
                'PutPublicAccessBlock/GetPublicAccessBlock: all protections on',
                {'PutPublicAccessBlock', 'GetPublicAccessBlock'},
                lambda: self._pab_round_trip(pab),
            )
            self._record_provider_aware(
                'DeletePublicAccessBlock: configuration removed',
                {'DeletePublicAccessBlock'},
                lambda: self.client.delete_public_access_block(Bucket=self.bucket),
            )
            self._record_provider_aware(
                'GetPublicAccessBlock: deleted configuration is absent',
                {'GetPublicAccessBlock'},
                lambda: self.client.get_public_access_block(Bucket=self.bucket),
                expect_error=True,
            )

            self._record_provider_aware(
                'GetBucketAccelerateConfiguration: initial state',
                {'GetBucketAccelerateConfiguration'},
                lambda: self.client.get_bucket_accelerate_configuration(Bucket=self.bucket),
            )
            self._record_provider_aware(
                'Put/GetBucketAccelerateConfiguration: Enabled state',
                {'PutBucketAccelerateConfiguration', 'GetBucketAccelerateConfiguration'},
                lambda: self._accelerate_round_trip('Enabled'),
            )
            self._record_provider_aware(
                'PutBucketAccelerateConfiguration: Suspended state',
                {'PutBucketAccelerateConfiguration'},
                lambda: self.client.put_bucket_accelerate_configuration(
                    Bucket=self.bucket, AccelerateConfiguration={'Status': 'Suspended'}
                ),
            )
            self._record_provider_aware(
                'GetBucketAccelerateConfiguration: Suspended round trip',
                {'GetBucketAccelerateConfiguration'},
                lambda: self.client.get_bucket_accelerate_configuration(Bucket=self.bucket),
                check=lambda response: self._assert_equal(
                    response.get('Status'), 'Suspended'
                ),
            )
            self._record_provider_aware(
                'PutBucketAccelerateConfiguration: invalid state rejected',
                {'PutBucketAccelerateConfiguration'},
                lambda: self.client.put_bucket_accelerate_configuration(
                    Bucket=self.bucket, AccelerateConfiguration={'Status': 'Paused'}
                ),
                expect_error=True,
            )

            self._record(
                'GetBucketRequestPayment: initial state',
                lambda: self.client.get_bucket_request_payment(Bucket=self.bucket),
            )
            self._record(
                'Put/GetBucketRequestPayment: BucketOwner state',
                lambda: self._request_payment_round_trip('BucketOwner'),
            )
            self._record(
                'Put/GetBucketRequestPayment: Requester state',
                lambda: self._request_payment_round_trip('Requester'),
            )
            self._record(
                'PutBucketRequestPayment: reset billing owner',
                lambda: self._request_payment_round_trip('BucketOwner'),
            )
            self._record(
                'PutBucketRequestPayment: invalid payer rejected',
                lambda: self.client.put_bucket_request_payment(
                    Bucket=self.bucket,
                    RequestPaymentConfiguration={'Payer': 'AccountOwner'},
                ),
                expect_error=True,
            )

            ownership = {'Rules': [{'ObjectOwnership': 'BucketOwnerEnforced'}]}
            self._record(
                'Put/GetBucketOwnershipControls: BucketOwnerEnforced',
                lambda: self._ownership_round_trip(ownership),
            )
            self._record(
                'PutBucketOwnershipControls: invalid ownership value rejected',
                lambda: self.client.put_bucket_ownership_controls(
                    Bucket=self.bucket,
                    OwnershipControls={'Rules': [{'ObjectOwnership': 'InvalidMode'}]},
                ),
                expect_error=True,
            )
            self._record(
                'DeleteBucketOwnershipControls: configuration removed',
                lambda: self.client.delete_bucket_ownership_controls(Bucket=self.bucket),
            )
            self._record(
                'GetBucketOwnershipControls: deleted configuration is absent',
                lambda: self.client.get_bucket_ownership_controls(Bucket=self.bucket),
                expect_error=True,
            )

            # Empty and one-byte objects, exact and over-limit key lengths.
            empty_key = self._key('empty')
            byte_key = self._key('one-byte')
            self._record(
                'PutObject/GetObject: zero-byte object',
                lambda: self._object_round_trip(empty_key, b''),
            )
            self._record(
                'PutObject/GetObject: one-byte object',
                lambda: self._object_round_trip(byte_key, b'x'),
            )
            self._record(
                'Conditional PutObject If-Match: matching ETag succeeds under AES256',
                lambda: self._conditional_put_if_match_success(),
            )
            self._record(
                'Conditional PutObject If-Match: stale ETag rejected under AES256',
                lambda: self._conditional_put_if_match_rejected(),
            )
            self._record(
                "Conditional PutObject If-None-Match '*': absent key succeeds under AES256",
                lambda: self._conditional_put_if_none_match_success(),
            )
            self._record(
                "Conditional PutObject If-None-Match '*': existing key rejected under AES256",
                lambda: self._conditional_put_if_none_match_rejected(),
            )
            max_key = 'k' * 1024
            self.test_keys.add(max_key)
            self._record(
                'PutObject/HeadObject: maximum 1,024-byte key',
                lambda: self._max_key_round_trip(max_key),
            )
            utf8_max_key = 'é' * 512
            self.test_keys.add(utf8_max_key)
            self._record(
                'PutObject/HeadObject: maximum 1,024-byte UTF-8 key',
                lambda: self._max_key_round_trip(utf8_max_key),
            )
            self._record(
                'PutObject: 1,025-byte key rejected',
                lambda: self.client.put_object(Bucket=self.bucket, Key='k' * 1025, Body=b'x'),
                expect_error=True,
            )
            self._record(
                'PutObject: 1,025-byte UTF-8 key rejected',
                lambda: self.client.put_object(
                    Bucket=self.bucket, Key='a' + ('é' * 512), Body=b'x'
                ),
                expect_error=True,
            )
            self._record(
                'PutObject: empty key rejected',
                lambda: self.client.put_object(Bucket=self.bucket, Key='', Body=b'x'),
                expect_error=True,
            )

            tag_key = self._key('object-tags')
            self._record(
                'PutObjectTagging/GetObjectTagging: maximum 10 tags',
                lambda: self._object_tag_round_trip(tag_key, 10),
            )
            self._record(
                'PutObjectTagging: 11 tags rejected',
                lambda: self._put_tags(self.bucket, tag_key, 11),
                expect_error=True,
            )
            self._record(
                'PutObjectTagging: 129-character key rejected',
                lambda: self.client.put_object_tagging(
                    Bucket=self.bucket,
                    Key=tag_key,
                    Tagging={'TagSet': [{'Key': 'k' * 129, 'Value': 'v'}]},
                ),
                expect_error=True,
            )
            self._record(
                'PutObjectTagging: 257-character value rejected',
                lambda: self.client.put_object_tagging(
                    Bucket=self.bucket,
                    Key=tag_key,
                    Tagging={'TagSet': [{'Key': 'k', 'Value': 'v' * 257}]},
                ),
                expect_error=True,
            )
            self._record(
                'PutObjectTagging: duplicate keys rejected',
                lambda: self.client.put_object_tagging(
                    Bucket=self.bucket,
                    Key=tag_key,
                    Tagging={'TagSet': [
                        {'Key': 'duplicate', 'Value': 'one'},
                        {'Key': 'duplicate', 'Value': 'two'},
                    ]},
                ),
                expect_error=True,
            )
            self._record(
                'GetObjectTagging: rejected write preserved 10 tags',
                lambda: self.client.get_object_tagging(Bucket=self.bucket, Key=tag_key),
                check=lambda response: self._assert_equal(len(response.get('TagSet', [])), 10),
            )
            self._record(
                'PutObjectTagging: empty tag set rejected',
                lambda: self.client.put_object_tagging(
                    Bucket=self.bucket, Key=tag_key, Tagging={'TagSet': []}
                ),
                expect_error=True,
            )
            self._record(
                'DeleteObjectTagging: tags removed',
                lambda: self.client.delete_object_tagging(Bucket=self.bucket, Key=tag_key),
            )
            self._record(
                'GetObjectTagging: deleted tag set is absent',
                lambda: self.client.get_object_tagging(Bucket=self.bucket, Key=tag_key),
                expect_error=True,
            )

            self._record_provider_aware(
                'PutObjectAcl/GetObjectAcl: private ACL round trip',
                {'PutObjectAcl', 'GetObjectAcl'},
                lambda: self._object_acl_round_trip(tag_key),
            )
            self._record_provider_aware(
                'PutObjectAcl: invalid canned ACL is rejected',
                {'PutObjectAcl'},
                lambda: self.client.put_object_acl(
                    Bucket=self.bucket, Key=tag_key, ACL='not-a-canned-acl'
                ),
                expect_error=True,
            )
            self._record(
                'GetObjectAttributes: metadata attributes',
                lambda: self.client.get_object_attributes(
                    Bucket=self.bucket,
                    Key=tag_key,
                    ObjectAttributes=['ETag', 'ObjectSize', 'StorageClass'],
                ),
                check=lambda response: self._assert_equal(response.get('ObjectSize'), 12),
            )
            self._record(
                'GetObjectAttributes: missing key is rejected',
                lambda: self.client.get_object_attributes(
                    Bucket=self.bucket,
                    Key=f'missing-{uuid.uuid4().hex}',
                    ObjectAttributes=['ETag'],
                ),
                expect_error=True,
            )
            self._record(
                'GetObjectTorrent: object torrent stream',
                lambda: self._object_torrent(byte_key),
            )
            self._record(
                'GetObjectTorrent: missing key is rejected',
                lambda: self.client.get_object_torrent(
                    Bucket=self.bucket, Key=f'missing-{uuid.uuid4().hex}'
                ),
                expect_error=True,
            )
            get_part_key = self._key('get-part')
            get_part_fixture_ready = self._record(
                'CreateMultipartUpload/UploadPart: GetPart fixture',
                lambda: self._create_get_part_fixture(get_part_key),
            )
            if get_part_fixture_ready:
                self._record(
                    'GetPart: exact range returns uploaded bytes',
                    lambda: self._get_part_round_trip(get_part_key),
                )
                self._record(
                    'GetPart: maximum part number 10000',
                    lambda: self._get_part_round_trip(get_part_key, part_number=10000),
                )
                self._record(
                    'GetPart: part number below minimum rejected',
                    lambda: self.client.get_part(
                        Bucket=self.bucket,
                        Key=get_part_key,
                        UploadId=self.get_part_upload_id,
                        PartNumber=0,
                    ),
                    expect_error='either',
                )
                self._record(
                    'GetPart: part number above maximum rejected',
                    lambda: self.client.get_part(
                        Bucket=self.bucket,
                        Key=get_part_key,
                        UploadId=self.get_part_upload_id,
                        PartNumber=10001,
                    ),
                    expect_error='either',
                )
                self._record(
                    'GetPart: range past the uploaded part rejected',
                    lambda: self.client.get_part(
                        Bucket=self.bucket,
                        Key=get_part_key,
                        UploadId=self.get_part_upload_id,
                        PartNumber=1,
                        Range='bytes=17-18',
                    ),
                    expect_error=True,
                )
                self._record(
                    'GetPart: missing upload ID is rejected',
                    lambda: self.client.get_part(
                        Bucket=self.bucket,
                        Key=get_part_key,
                        UploadId=f'missing-{uuid.uuid4().hex}',
                        PartNumber=1,
                    ),
                    expect_error=True,
                )
                self._record(
                    'AbortMultipartUpload: remove GetPart fixture',
                    lambda: self._abort_get_part_fixture(get_part_key),
                )
            else:
                self._record_skip(
                    'GetPart: positive and boundary checks',
                    'The multipart fixture could not be created, so part reads were not attempted.',
                )
            self._record(
                'RestoreObject: standard-tier object is rejected',
                lambda: self.client.restore_object(
                    Bucket=self.bucket,
                    Key=tag_key,
                    RestoreRequest={
                        'Days': 1,
                        'GlacierJobParameters': {'Tier': 'Standard'},
                    },
                ),
                expect_error=True,
            )
            self._record_skip(
                'RestoreObject: archive restore round trip',
                'A positive restore test needs an archived fixture and can trigger retrieval charges; no archive fixture is configured.',
            )
            missing_key = f'missing-{uuid.uuid4().hex}'
            self._record(
                'GetObject: missing key is rejected',
                lambda: self.client.get_object(Bucket=self.bucket, Key=missing_key),
                expect_error=True,
            )
            self._record(
                'HeadObject: missing key is rejected',
                lambda: self.client.head_object(Bucket=self.bucket, Key=missing_key),
                expect_error=True,
            )
            self._record_provider_aware(
                'GetObjectAcl: missing key is rejected',
                {'GetObjectAcl'},
                lambda: self.client.get_object_acl(Bucket=self.bucket, Key=missing_key),
                expect_error=True,
            )
            self._record(
                'GetObjectTagging: missing key is rejected',
                lambda: self.client.get_object_tagging(Bucket=self.bucket, Key=missing_key),
                expect_error=True,
            )
            self._record(
                'CopyObject: missing source is rejected',
                lambda: self.client.copy_object(
                    CopySource={'Bucket': self.bucket, 'Key': missing_key},
                    Bucket=self.bucket,
                    Key=self._key('copy-destination'),
                ),
                expect_error=True,
            )
            self._record(
                'CopyObject: encrypted source copied to AES256 destination',
                lambda: self._encrypted_copy_round_trip(),
            )
            self._record(
                'DeleteObject: encrypted object removed',
                lambda: self._encrypted_delete_round_trip(),
            )
            self._record(
                'DeleteObjects: two encrypted objects removed',
                lambda: self._encrypted_delete_objects_round_trip(),
            )
            self._record(
                'DeleteObject: deleting a missing key is idempotent',
                lambda: self.client.delete_object(Bucket=self.bucket, Key=missing_key),
            )

            # ListObjectsV2 accepts a limit of 1,000; larger inputs must never
            # cause more than the protocol maximum to be returned.
            for limit in (0, 1, 1000, 1001):
                self._record(
                    f'ListObjectsV2: MaxKeys={limit}',
                    lambda limit=limit: self.client.list_objects_v2(
                        Bucket=self.bucket, MaxKeys=limit
                    ),
                    check=lambda response, limit=limit: (
                        self._assert_equal(response.get('KeyCount', 0), 0)
                        if limit == 0
                        else self._assert_at_most(response.get('KeyCount', 0), 1000)
                    ),
                    expect_error='either' if limit in (0, 1001) else False,
                )
            for limit in (0, 1, 1000, 1001):
                self._record(
                    f'ListObjectVersions: MaxKeys={limit}',
                    lambda limit=limit: self.client.list_object_versions(
                        Bucket=self.bucket, MaxKeys=limit
                    ),
                    check=lambda response, limit=limit: (
                        self._assert_equal(
                            len(response.get('Versions', []))
                            + len(response.get('DeleteMarkers', [])),
                            0,
                        )
                        if limit == 0
                        else self._assert_at_most(
                            len(response.get('Versions', []))
                            + len(response.get('DeleteMarkers', [])),
                            1000,
                        )
                    ),
                    expect_error='either' if limit in (0, 1001) else False,
                )
            for limit in (0, 1, 1000, 1001):
                self._record(
                    f'ListObjects v1: MaxKeys={limit}',
                    lambda limit=limit: self.client.list_objects(
                        Bucket=self.bucket, MaxKeys=limit
                    ),
                    check=lambda response, limit=limit: (
                        self._assert_equal(len(response.get('Contents', [])), 0)
                        if limit == 0
                        else self._assert_at_most(len(response.get('Contents', [])), 1000)
                    ),
                    expect_error='either' if limit in (0, 1001) else False,
                )

            # DeleteObjects has a 1,000-key request limit. Keys are generated
            # and absent, so the maximum-size request cannot remove user data.
            self._record(
                'DeleteObjects: empty request rejected',
                lambda: self.client.delete_objects(
                    Bucket=self.bucket, Delete={'Objects': []}
                ),
                expect_error=True,
            )
            for count in (1, 1000):
                keys = [{'Key': f'absent-{uuid.uuid4().hex}-{i}'} for i in range(count)]
                self._record(
                    f'DeleteObjects: {count}-key request boundary',
                    lambda keys=keys: self.client.delete_objects(
                        Bucket=self.bucket, Delete={'Objects': keys, 'Quiet': True}
                    ),
                )
            overflow = [{'Key': f'absent-{uuid.uuid4().hex}-{i}'} for i in range(1001)]
            self._record(
                'DeleteObjects: 1,001-key request rejected',
                lambda: self.client.delete_objects(
                    Bucket=self.bucket, Delete={'Objects': overflow, 'Quiet': True}
                ),
                expect_error=True,
            )

            # Exercise versioned object reads and delete markers with default
            # encryption enabled, after the large absent-key delete probes.
            self._record(
                'PutBucketVersioning: enable for encrypted version cases',
                lambda: self.client.put_bucket_versioning(
                    Bucket=self.bucket,
                    VersioningConfiguration={'Status': 'Enabled'},
                ),
            )
            self._record(
                'Put/GetObject/ListObjectVersions: encrypted version workflow',
                lambda: self._encrypted_version_round_trip(),
            )
            self._record(
                'PutBucketVersioning: suspend after encrypted version cases',
                lambda: self.client.put_bucket_versioning(
                    Bucket=self.bucket,
                    VersioningConfiguration={'Status': 'Suspended'},
                ),
            )

            # Lifecycle supports at most 1,000 rules. Disabled rules with a
            # one-day expiration are inert during this bounded test run.
            lifecycle_1000 = [
                {
                    'ID': f'limit-{i:04d}',
                    'Status': 'Disabled',
                    'Filter': {'Prefix': 'api-matrix/'},
                    'Expiration': {'Days': 1},
                }
                for i in range(1000)
            ]
            self._record(
                'PutBucketLifecycleConfiguration/Get: maximum 1,000 rules',
                lambda: self._lifecycle_round_trip(lifecycle_1000),
            )
            self._record(
                'PutBucketLifecycleConfiguration: 1,001 rules rejected',
                lambda: self.client.put_bucket_lifecycle_configuration(
                    Bucket=self.bucket,
                    LifecycleConfiguration={'Rules': lifecycle_1000 + [{
                        'ID': 'overflow',
                        'Status': 'Disabled',
                        'Filter': {'Prefix': 'api-matrix/'},
                        'Expiration': {'Days': 1},
                    }]},
                ),
                expect_error=True,
            )
            self._record(
                'PutBucketLifecycleConfiguration: zero-day expiration rejected',
                lambda: self.client.put_bucket_lifecycle_configuration(
                    Bucket=self.bucket,
                    LifecycleConfiguration={'Rules': [{
                        'ID': 'invalid-zero-days',
                        'Status': 'Disabled',
                        'Filter': {'Prefix': 'api-matrix/'},
                        'Expiration': {'Days': 0},
                    }]},
                ),
                expect_error=True,
            )
            self._record(
                'DeleteBucketLifecycleConfiguration: rules removed',
                lambda: self.client.delete_bucket_lifecycle(Bucket=self.bucket),
            )
            self._record(
                'GetBucketLifecycleConfiguration: deleted configuration is absent',
                lambda: self.client.get_bucket_lifecycle_configuration(Bucket=self.bucket),
                expect_error=True,
            )
            legacy_lifecycle = {
                'Rules': [{
                    'ID': 'legacy-disabled',
                    'Prefix': 'api-matrix/',
                    'Status': 'Disabled',
                    'Expiration': {'Days': 1},
                }]
            }
            self._record(
                'Put/GetBucketLifecycle: legacy API round trip',
                lambda: self._legacy_lifecycle_round_trip(legacy_lifecycle),
            )
            self._record(
                'PutBucketLifecycle: invalid rule status rejected',
                lambda: self.client.put_bucket_lifecycle(
                    Bucket=self.bucket,
                    LifecycleConfiguration={'Rules': [{
                        'ID': 'invalid-status',
                        'Prefix': 'api-matrix/',
                        'Status': 'Paused',
                        'Expiration': {'Days': 1},
                    }]},
                ),
                expect_error=True,
            )
            self._record(
                'DeleteBucketLifecycle: legacy configuration removed',
                lambda: self.client.delete_bucket_lifecycle(Bucket=self.bucket),
            )
            self._record(
                'GetBucketLifecycle: deleted configuration is absent',
                lambda: self.client.get_bucket_lifecycle(Bucket=self.bucket),
                expect_error=True,
            )

            analytics = {
                'Id': self.analytics_id,
                'StorageClassAnalysis': {},
            }
            self._record_provider_aware(
                'Put/Get/List/DeleteBucketAnalyticsConfiguration',
                {
                    'PutBucketAnalyticsConfiguration',
                    'GetBucketAnalyticsConfiguration',
                    'ListBucketAnalyticsConfigurations',
                    'DeleteBucketAnalyticsConfiguration',
                },
                lambda: self._analytics_round_trip(analytics),
            )
            self._record_provider_aware(
                'ListBucketAnalyticsConfigurations: missing bucket rejected',
                {'ListBucketAnalyticsConfigurations'},
                lambda: self.client.list_bucket_analytics_configurations(
                    Bucket=missing_bucket
                ),
                expect_error=True,
            )
            self._record_provider_aware(
                'PutBucketAnalyticsConfiguration: invalid configuration rejected',
                {'PutBucketAnalyticsConfiguration'},
                lambda: self.client.put_bucket_analytics_configuration(
                    Bucket=self.bucket,
                    Id=self.analytics_id,
                    AnalyticsConfiguration={
                        'Id': self.analytics_id,
                        'StorageClassAnalysis': {'InvalidField': True},
                    },
                ),
                expect_error=True,
            )
            self._record_provider_aware(
                'DeleteBucketAnalyticsConfiguration: configuration removed',
                {'DeleteBucketAnalyticsConfiguration'},
                lambda: self.client.delete_bucket_analytics_configuration(
                    Bucket=self.bucket, Id=self.analytics_id
                ),
            )

            tiering = {
                'Id': self.tiering_id,
                'Status': 'Disabled',
                'Tierings': [{'Days': 90, 'AccessTier': 'ARCHIVE_ACCESS'}],
                'Filter': {'Prefix': 'api-matrix/'},
            }
            self._record(
                'Put/Get/List/DeleteBucketIntelligentTieringConfiguration',
                lambda: self._tiering_round_trip(tiering),
            )
            self._record(
                'ListBucketIntelligentTieringConfigurations: missing bucket rejected',
                lambda: self.client.list_bucket_intelligent_tiering_configurations(
                    Bucket=missing_bucket
                ),
                expect_error=True,
            )
            self._record(
                'PutBucketIntelligentTieringConfiguration: invalid status rejected',
                lambda: self.client.put_bucket_intelligent_tiering_configuration(
                    Bucket=self.bucket,
                    Id=self.tiering_id,
                    IntelligentTieringConfiguration={
                        'Id': self.tiering_id,
                        'Status': 'Paused',
                        'Tierings': [{'Days': 90, 'AccessTier': 'ARCHIVE_ACCESS'}],
                    },
                ),
                expect_error=True,
            )
            self._record(
                'DeleteBucketIntelligentTieringConfiguration: configuration removed',
                lambda: self.client.delete_bucket_intelligent_tiering_configuration(
                    Bucket=self.bucket, Id=self.tiering_id
                ),
            )

            metrics = {
                'Id': self.metrics_id,
                'Filter': {'Prefix': 'api-matrix/'},
            }
            self._record_provider_aware(
                'Put/Get/List/DeleteBucketMetricsConfiguration',
                {
                    'PutBucketMetricsConfiguration',
                    'GetBucketMetricsConfiguration',
                    'ListBucketMetricsConfigurations',
                    'DeleteBucketMetricsConfiguration',
                },
                lambda: self._metrics_round_trip(metrics),
            )
            self._record_provider_aware(
                'ListBucketMetricsConfigurations: missing bucket rejected',
                {'ListBucketMetricsConfigurations'},
                lambda: self.client.list_bucket_metrics_configurations(
                    Bucket=missing_bucket
                ),
                expect_error=True,
            )
            self._record_provider_aware(
                'PutBucketMetricsConfiguration: empty ID rejected',
                {'PutBucketMetricsConfiguration'},
                lambda: self.client.put_bucket_metrics_configuration(
                    Bucket=self.bucket,
                    Id='',
                    MetricsConfiguration={'Id': '', 'Filter': {'Prefix': 'api-matrix/'}},
                ),
                expect_error=True,
            )
            self._record_provider_aware(
                'DeleteBucketMetricsConfiguration: configuration removed',
                {'DeleteBucketMetricsConfiguration'},
                lambda: self.client.delete_bucket_metrics_configuration(
                    Bucket=self.bucket, Id=self.metrics_id
                ),
            )

            inventory_destination = {
                'S3BucketDestination': {
                    'Bucket': f'arn:aws:s3:::{self.destination_bucket}',
                    'Format': 'CSV',
                }
            }
            inventory = {
                'Destination': inventory_destination,
                'IsEnabled': False,
                'Filter': {'Prefix': 'api-matrix/'},
                'Id': self.inventory_id,
                'IncludedObjectVersions': 'Current',
                'Schedule': {'Frequency': 'Daily'},
            }
            self._record(
                'Put/Get/List/DeleteBucketInventoryConfiguration: disabled schedule',
                lambda: self._inventory_round_trip(inventory),
            )
            self._record(
                'ListBucketInventoryConfigurations: missing bucket rejected',
                lambda: self.client.list_bucket_inventory_configurations(
                    Bucket=missing_bucket
                ),
                expect_error=True,
            )
            self._record(
                'PutBucketInventoryConfiguration: invalid version mode rejected',
                lambda: self.client.put_bucket_inventory_configuration(
                    Bucket=self.bucket,
                    Id=self.inventory_id,
                    InventoryConfiguration=dict(
                        inventory, IncludedObjectVersions='CurrentOnly'
                    ),
                ),
                expect_error=True,
            )
            self._record(
                'DeleteBucketInventoryConfiguration: configuration removed',
                lambda: self.client.delete_bucket_inventory_configuration(
                    Bucket=self.bucket, Id=self.inventory_id
                ),
            )

            self._record(
                'GetBucketReplication: no configuration',
                lambda: self.client.get_bucket_replication(Bucket=self.bucket),
                expect_error=True,
            )
            replication_role_arn = self.config.config.get('replication_role_arn')
            replication = {
                'Role': replication_role_arn or '',
                'Rules': [{
                    'ID': 'api-matrix-disabled',
                    'Priority': 1,
                    'Status': 'Disabled',
                    'Filter': {'Prefix': 'api-matrix/'},
                    'Destination': {
                        'Bucket': f'arn:aws:s3:::{self.destination_bucket}'
                    },
                }],
            }
            if replication_role_arn:
                self._record(
                    'Put/GetBucketReplication: disabled rule',
                    lambda: self._replication_round_trip(replication),
                )
            else:
                self._record_skip(
                    'Put/GetBucketReplication: disabled rule',
                    'Set replication_role_arn in the provider config to test a valid replication role.',
                )
            self._record(
                'PutBucketReplication: invalid status rejected',
                lambda: self.client.put_bucket_replication(
                    Bucket=self.bucket,
                    ReplicationConfiguration={
                        'Role': replication['Role'],
                        'Rules': [{
                            'Status': 'Paused',
                            'Destination': replication['Rules'][0]['Destination'],
                        }],
                    },
                ),
                expect_error=True,
            )
            self._record(
                'DeleteBucketReplication: configuration removed',
                lambda: self.client.delete_bucket_replication(Bucket=self.bucket),
            )


            # A Deny-only test policy grants no access and applies to one
            # nonexistent marker key. Remove it immediately after verification.
            policy = {
                'Version': '2012-10-17',
                'Statement': [{
                    'Effect': 'Deny',
                    'Principal': '*',
                    'Action': 's3:DeleteObject',
                    'Resource': f'arn:aws:s3:::{self.bucket}/__matrix_marker__',
                }],
            }
            self._record(
                'PutBucketPolicy/GetBucketPolicy: scoped Deny policy round trip',
                lambda: self._policy_round_trip(policy),
            )
            self._record(
                'GetBucketPolicyStatus: Deny-only policy is not public',
                lambda: self.client.get_bucket_policy_status(Bucket=self.bucket),
                check=lambda response: self._assert_equal(
                    response.get('PolicyStatus', {}).get('IsPublic'), False
                ),
            )
            self._record(
                'PutBucketPolicy: malformed JSON rejected',
                lambda: self.client.put_bucket_policy(Bucket=self.bucket, Policy='{invalid'),
                expect_error=True,
            )
            self._record(
                'DeleteBucketPolicy: policy removed',
                lambda: self.client.delete_bucket_policy(Bucket=self.bucket),
            )
            self._record(
                'GetBucketPolicy: deleted policy is absent',
                lambda: self.client.get_bucket_policy(Bucket=self.bucket),
                expect_error=True,
            )

            self._record(
                'PutBucketEncryption/GetBucketEncryption: AES256',
                lambda: self._encryption_round_trip(),
            )
            self._record(
                'PutBucketEncryption: invalid algorithm rejected',
                lambda: self.client.put_bucket_encryption(
                    Bucket=self.bucket,
                    ServerSideEncryptionConfiguration={'Rules': [{
                        'ApplyServerSideEncryptionByDefault': {'SSEAlgorithm': 'AES512'}
                    }]},
                ),
                expect_error=True,
            )
            self._record(
                'DeleteBucketEncryption: configuration removed',
                lambda: self.client.delete_bucket_encryption(Bucket=self.bucket),
            )
            self._record(
                'GetBucketEncryption: deleted configuration is absent',
                lambda: self.client.get_bucket_encryption(Bucket=self.bucket),
                expect_error=True,
            )
            # SelectObjectContent is an object API too; re-enable the default
            # after the delete-configuration boundary case above.
            self._record(
                'PutBucketEncryption: re-enable AES256 for remaining object cases',
                lambda: self._encryption_round_trip(),
            )

            self._record(
                'Put/GetBucketNotificationConfiguration: empty configuration',
                lambda: self._notification_round_trip(),
            )
            self._record(
                'PutBucketNotificationConfiguration: invalid destination rejected',
                lambda: self.client.put_bucket_notification_configuration(
                    Bucket=self.bucket,
                    NotificationConfiguration={'LambdaFunctionConfigurations': [{
                        'Id': 'invalid-target',
                        'LambdaFunctionArn': 'not-an-arn',
                        'Events': ['s3:ObjectCreated:*'],
                    }]},
                ),
                expect_error=True,
            )
            self._record(
                'PutBucketNotificationConfiguration: clear after negative case',
                lambda: self.client.put_bucket_notification_configuration(
                    Bucket=self.bucket, NotificationConfiguration={}
                ),
            )
            self._record_skip(
                'PutBucketNotificationConfiguration: active destination delivery',
                'A positive delivery test needs an SNS, SQS, or Lambda destination ARN and permissions.',
            )
            self._record(
                'Put/GetBucketNotification: legacy API round trip',
                lambda: self._legacy_notification_round_trip(),
            )
            self._record(
                'PutBucketNotification: invalid event destination rejected',
                lambda: self.client.put_bucket_notification(
                    Bucket=self.bucket,
                    NotificationConfiguration={'LambdaFunctionConfiguration': [{
                        'Id': 'invalid-target',
                        'LambdaFunctionArn': 'not-an-arn',
                        'Events': ['s3:ObjectCreated:*'],
                    }]},
                ),
                expect_error=True,
            )
            self._record(
                'PutBucketNotification: clear legacy configuration',
                lambda: self.client.put_bucket_notification(
                    Bucket=self.bucket, NotificationConfiguration={}
                ),
            )

            website = {
                'IndexDocument': {'Suffix': 'index.html'},
                'ErrorDocument': {'Key': 'error.html'},
            }
            self._record(
                'Put/GetBucketWebsite: index and error documents',
                lambda: self._website_round_trip(website),
            )
            self._record(
                'PutBucketWebsite: missing index document rejected',
                lambda: self.client.put_bucket_website(
                    Bucket=self.bucket,
                    WebsiteConfiguration={'ErrorDocument': {'Key': 'error.html'}},
                ),
                expect_error=True,
            )
            self._record(
                'DeleteBucketWebsite: configuration removed',
                lambda: self.client.delete_bucket_website(Bucket=self.bucket),
            )
            self._record(
                'GetBucketWebsite: deleted configuration is absent',
                lambda: self.client.get_bucket_website(Bucket=self.bucket),
                expect_error=True,
            )

            self._record(
                'Put/GetBucketLogging: disabled logging state',
                lambda: self._logging_round_trip(),
            )
            self._record(
                'PutBucketLogging: invalid target rejected',
                lambda: self.client.put_bucket_logging(
                    Bucket=self.bucket,
                    BucketLoggingStatus={'LoggingEnabled': {
                        'TargetBucket': f'missing-{uuid.uuid4().hex}',
                        'TargetPrefix': 'api-matrix/',
                    }},
                ),
                expect_error=True,
            )
            self._record(
                'PutBucketLogging: disabled state restored',
                lambda: self.client.put_bucket_logging(
                    Bucket=self.bucket, BucketLoggingStatus={}
                ),
            )
            self._record_skip(
                'PutBucketLogging: enabled delivery',
                'A positive delivery test needs a separate target bucket configured for log delivery.',
            )

            select_key = self._key('select.csv')
            select_body = b'id,name\n1,Ada\n2,Lin\n'
            self._record(
                'SelectObjectContent: CSV query round trip',
                lambda: self._select_csv_round_trip(select_key, select_body),
            )
            self._record(
                'SelectObjectContent: invalid SQL rejected',
                lambda: self._select_invalid_sql(select_key),
                expect_error=True,
            )
            self._record(
                'SelectObjectContent: missing key rejected',
                lambda: self.client.select_object_content(
                    Bucket=self.bucket,
                    Key=f'missing-{uuid.uuid4().hex}',
                    ExpressionType='SQL',
                    Expression='SELECT * FROM S3Object',
                    InputSerialization={
                        'CSV': {'FileHeaderInfo': 'USE'},
                        'CompressionType': 'NONE',
                    },
                    OutputSerialization={'CSV': {}},
                ),
                expect_error=True,
            )

            self._record(
                'DeleteBucket: non-empty bucket is rejected',
                lambda: self.client.delete_bucket(Bucket=self.bucket),
                expect_error=True,
            )
        finally:
            self._cleanup()

        passed = sum(item['status'] == 'success' for item in self.results)
        failed = sum(item['status'] == 'error' for item in self.results)
        skipped = sum(item['status'] == 'skip' for item in self.results)
        print(
            f'API matrix summary: {passed} passed, {failed} failed, '
            f'{skipped} skipped, {len(self.results)} total'
        )
        return 0 if failed == 0 else 1

    def _assert_equal(self, actual, expected):
        if actual != expected:
            raise AssertionError(f'expected {expected!r}, received {actual!r}')

    def _assert_at_most(self, actual, maximum):
        if actual > maximum:
            raise AssertionError(f'expected at most {maximum}, received {actual}')

    def _assert_true(self, condition, message='condition was false'):
        if not condition:
            raise AssertionError(message)

    def _bucket_acl_round_trip(self):
        self.client.put_bucket_acl(Bucket=self.bucket, ACL='private')
        return self.client.get_bucket_acl(Bucket=self.bucket)

    def _cors_round_trip(self, rules):
        self.client.put_bucket_cors(
            Bucket=self.bucket, CORSConfiguration={'CORSRules': rules}
        )
        response = self.client.get_bucket_cors(Bucket=self.bucket)
        self._assert_equal(len(response.get('CORSRules', [])), len(rules))
        return response

    def _pab_round_trip(self, configuration):
        self.client.put_public_access_block(
            Bucket=self.bucket,
            PublicAccessBlockConfiguration=configuration,
        )
        response = self.client.get_public_access_block(Bucket=self.bucket)
        self._assert_equal(response.get('PublicAccessBlockConfiguration'), configuration)
        return response

    def _request_payment_round_trip(self, payer):
        self.client.put_bucket_request_payment(
            Bucket=self.bucket,
            RequestPaymentConfiguration={'Payer': payer},
        )
        response = self.client.get_bucket_request_payment(Bucket=self.bucket)
        self._assert_equal(
            response.get('Payer'),
            payer,
        )
        return response

    def _list_buckets_max_boundary(self, max_buckets):
        response = self.client.list_buckets(MaxBuckets=max_buckets)
        self._assert_at_most(len(response.get('Buckets', [])), max_buckets)
        return response

    def _accelerate_round_trip(self, status):
        self.client.put_bucket_accelerate_configuration(
            Bucket=self.bucket,
            AccelerateConfiguration={'Status': status},
        )
        response = self.client.get_bucket_accelerate_configuration(Bucket=self.bucket)
        self._assert_equal(response.get('Status'), status)
        return response

    def _ownership_round_trip(self, ownership_controls):
        self.client.put_bucket_ownership_controls(
            Bucket=self.bucket,
            OwnershipControls=ownership_controls,
        )
        response = self.client.get_bucket_ownership_controls(Bucket=self.bucket)
        self._assert_equal(
            response.get('OwnershipControls'),
            ownership_controls,
        )
        return response

    def _object_round_trip(self, key, body):
        self.client.put_object(Bucket=self.bucket, Key=key, Body=body)
        response = self.client.get_object(Bucket=self.bucket, Key=key)
        content = response['Body'].read()
        self._assert_equal(content, body)
        self._assert_equal(response.get('ContentLength'), len(body))
        self._assert_equal(response.get('ServerSideEncryption'), 'AES256')
        return response

    def _assert_conditional_failure(self, operation, label):
        try:
            operation()
        except ClientError as exc:
            status = exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode')
            self._assert_true(status in (409, 412), f'{label}: expected HTTP 409/412, got {status}')
            return status
        raise AssertionError(f'{label}: request unexpectedly succeeded')

    def _conditional_put_if_match_success(self):
        key = self._key('if-match-success')
        self.client.put_object(Bucket=self.bucket, Key=key, Body=b'initial')
        etag = self.client.head_object(Bucket=self.bucket, Key=key)['ETag']
        self.client.put_object(
            Bucket=self.bucket, Key=key, Body=b'updated-by-if-match', IfMatch=etag
        )
        head = self.client.head_object(Bucket=self.bucket, Key=key)
        self._assert_equal(head.get('ServerSideEncryption'), 'AES256')
        body = self.client.get_object(Bucket=self.bucket, Key=key)['Body'].read()
        self._assert_equal(body, b'updated-by-if-match')
        return head

    def _conditional_put_if_match_rejected(self):
        key = self._key('if-match-rejected')
        self.client.put_object(Bucket=self.bucket, Key=key, Body=b'keep-this')
        status = self._assert_conditional_failure(
            lambda: self.client.put_object(
                Bucket=self.bucket, Key=key, Body=b'must-not-write', IfMatch='"stale-etag"'
            ),
            'stale If-Match',
        )
        head = self.client.head_object(Bucket=self.bucket, Key=key)
        self._assert_equal(head.get('ServerSideEncryption'), 'AES256')
        body = self.client.get_object(Bucket=self.bucket, Key=key)['Body'].read()
        self._assert_equal(body, b'keep-this')
        return {'HTTPStatusCode': status}

    def _conditional_put_if_none_match_success(self):
        key = self._key('if-none-match-success')
        self.client.put_object(
            Bucket=self.bucket, Key=key, Body=b'created-once', IfNoneMatch='*'
        )
        head = self.client.head_object(Bucket=self.bucket, Key=key)
        self._assert_equal(head.get('ServerSideEncryption'), 'AES256')
        body = self.client.get_object(Bucket=self.bucket, Key=key)['Body'].read()
        self._assert_equal(body, b'created-once')
        return head

    def _conditional_put_if_none_match_rejected(self):
        key = self._key('if-none-match-rejected')
        self.client.put_object(Bucket=self.bucket, Key=key, Body=b'keep-this')
        status = self._assert_conditional_failure(
            lambda: self.client.put_object(
                Bucket=self.bucket, Key=key, Body=b'must-not-write', IfNoneMatch='*'
            ),
            'If-None-Match * on existing key',
        )
        head = self.client.head_object(Bucket=self.bucket, Key=key)
        self._assert_equal(head.get('ServerSideEncryption'), 'AES256')
        body = self.client.get_object(Bucket=self.bucket, Key=key)['Body'].read()
        self._assert_equal(body, b'keep-this')
        return {'HTTPStatusCode': status}

    def _encrypted_copy_round_trip(self):
        source = self._key('encrypted-copy-source')
        destination = self._key('encrypted-copy-destination')
        self.client.put_object(Bucket=self.bucket, Key=source, Body=b'copy-me')
        self.client.copy_object(
            CopySource={'Bucket': self.bucket, 'Key': source},
            Bucket=self.bucket,
            Key=destination,
        )
        head = self.client.head_object(Bucket=self.bucket, Key=destination)
        self._assert_equal(head.get('ServerSideEncryption'), 'AES256')
        body = self.client.get_object(Bucket=self.bucket, Key=destination)['Body'].read()
        self._assert_equal(body, b'copy-me')
        return head

    def _encrypted_delete_round_trip(self):
        key = self._key('encrypted-delete')
        self.client.put_object(Bucket=self.bucket, Key=key, Body=b'delete-me')
        self._assert_equal(
            self.client.head_object(Bucket=self.bucket, Key=key).get('ServerSideEncryption'),
            'AES256',
        )
        self.client.delete_object(Bucket=self.bucket, Key=key)
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            status = exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode')
            self._assert_true(status in (403, 404), f'expected missing object, got HTTP {status}')
            return {'HTTPStatusCode': status}
        raise AssertionError('deleted object is still visible')

    def _encrypted_delete_objects_round_trip(self):
        keys = [self._key(f'encrypted-delete-bulk-{index}') for index in range(2)]
        for key in keys:
            self.client.put_object(Bucket=self.bucket, Key=key, Body=b'delete-me')
            self._assert_equal(
                self.client.head_object(Bucket=self.bucket, Key=key).get('ServerSideEncryption'),
                'AES256',
            )
        response = self.client.delete_objects(
            Bucket=self.bucket,
            Delete={'Objects': [{'Key': key} for key in keys], 'Quiet': True},
        )
        for key in keys:
            try:
                self.client.head_object(Bucket=self.bucket, Key=key)
            except ClientError as exc:
                status = exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode')
                self._assert_true(status in (403, 404), f'expected missing object, got HTTP {status}')
            else:
                raise AssertionError(f'deleted object is still visible: {key}')
        return response

    def _encrypted_version_round_trip(self):
        key = self._key('encrypted-versioning')
        first = self.client.put_object(
            Bucket=self.bucket, Key=key, Body=b'version-one'
        )
        first_version = first.get('VersionId')
        self._assert_true(first_version not in (None, 'null'))
        first_head = self.client.head_object(
            Bucket=self.bucket, Key=key, VersionId=first_version
        )
        self._assert_equal(first_head.get('ServerSideEncryption'), 'AES256')

        second = self.client.put_object(
            Bucket=self.bucket, Key=key, Body=b'version-two'
        )
        second_version = second.get('VersionId')
        self._assert_true(second_version not in (None, 'null'))
        self._assert_true(second_version != first_version)
        second_head = self.client.head_object(
            Bucket=self.bucket, Key=key, VersionId=second_version
        )
        self._assert_equal(second_head.get('ServerSideEncryption'), 'AES256')

        first_body = self.client.get_object(
            Bucket=self.bucket, Key=key, VersionId=first_version
        )['Body'].read()
        current_body = self.client.get_object(Bucket=self.bucket, Key=key)['Body'].read()
        self._assert_equal(first_body, b'version-one')
        self._assert_equal(current_body, b'version-two')

        deleted = self.client.delete_object(Bucket=self.bucket, Key=key)
        self._assert_true(deleted.get('DeleteMarker') is True)
        versions = self.client.list_object_versions(
            Bucket=self.bucket, Prefix=key
        )
        version_ids = {
            item.get('VersionId') for item in versions.get('Versions', [])
        }
        self._assert_true(first_version in version_ids)
        self._assert_true(second_version in version_ids)
        return {'versions': [first_version, second_version], 'delete_marker': True}

    def _max_key_round_trip(self, key):
        self.client.put_object(Bucket=self.bucket, Key=key, Body=b'x')
        response = self.client.head_object(Bucket=self.bucket, Key=key)
        self._assert_equal(response.get('ContentLength'), 1)
        self._assert_equal(response.get('ServerSideEncryption'), 'AES256')
        return response

    def _object_tag_round_trip(self, key, count):
        self.client.put_object(Bucket=self.bucket, Key=key, Body=b'tag boundary')
        self.test_keys.add(key)
        self._assert_equal(
            self.client.head_object(Bucket=self.bucket, Key=key).get('ServerSideEncryption'),
            'AES256',
        )
        self._put_tags(self.bucket, key, count)
        response = self.client.get_object_tagging(Bucket=self.bucket, Key=key)
        self._assert_equal(len(response.get('TagSet', [])), count)
        return response

    def _object_acl_round_trip(self, key):
        self.client.put_object_acl(Bucket=self.bucket, Key=key, ACL='private')
        return self.client.get_object_acl(Bucket=self.bucket, Key=key)

    def _object_torrent(self, key):
        response = self.client.get_object_torrent(Bucket=self.bucket, Key=key)
        torrent = response['Body'].read()
        self._assert_true(len(torrent) > 0)
        return response

    def _create_get_part_fixture(self, key):
        created = self.client.create_multipart_upload(Bucket=self.bucket, Key=key)
        self.get_part_upload_id = created['UploadId']
        for part_number in (1, 10000):
            self.client.upload_part(
                Bucket=self.bucket,
                Key=key,
                UploadId=self.get_part_upload_id,
                PartNumber=part_number,
                Body=b'get-part-boundary',
            )
        return created

    def _get_part_round_trip(self, key, part_number=1):
        response = self.client.get_part(
            Bucket=self.bucket,
            Key=key,
            UploadId=self.get_part_upload_id,
            PartNumber=part_number,
            Range='bytes=0-16',
        )
        body = response['Body'].read()
        self._assert_equal(body, b'get-part-boundary')
        self._assert_equal(response.get('ContentLength'), len(body))
        self._assert_equal(response.get('MultipartUploadStatus'), 'IN_PROGRESS')
        return response

    def _abort_get_part_fixture(self, key):
        response = self.client.abort_multipart_upload(
            Bucket=self.bucket,
            Key=key,
            UploadId=self.get_part_upload_id,
        )
        self.get_part_upload_id = None
        return response

    def _lifecycle_round_trip(self, rules):
        self.client.put_bucket_lifecycle_configuration(
            Bucket=self.bucket,
            LifecycleConfiguration={'Rules': rules},
        )
        response = self.client.get_bucket_lifecycle_configuration(Bucket=self.bucket)
        self._assert_equal(len(response.get('Rules', [])), len(rules))
        return response

    def _legacy_lifecycle_round_trip(self, configuration):
        self.client.put_bucket_lifecycle(
            Bucket=self.bucket,
            LifecycleConfiguration=configuration,
        )
        response = self.client.get_bucket_lifecycle(Bucket=self.bucket)
        self._assert_equal(
            response.get('Rules', [{}])[0].get('ID'),
            configuration['Rules'][0]['ID'],
        )
        return response

    def _analytics_round_trip(self, configuration):
        self.client.put_bucket_analytics_configuration(
            Bucket=self.bucket,
            Id=self.analytics_id,
            AnalyticsConfiguration=configuration,
        )
        response = self.client.get_bucket_analytics_configuration(
            Bucket=self.bucket, Id=self.analytics_id
        )
        self._assert_equal(
            response.get('AnalyticsConfiguration', {}).get('Id'),
            self.analytics_id,
        )
        listed = self.client.list_bucket_analytics_configurations(Bucket=self.bucket)
        ids = [item.get('Id') for item in listed.get('AnalyticsConfigurationList', [])]
        self._assert_true(self.analytics_id in ids)
        return response

    def _tiering_round_trip(self, configuration):
        self.client.put_bucket_intelligent_tiering_configuration(
            Bucket=self.bucket,
            Id=self.tiering_id,
            IntelligentTieringConfiguration=configuration,
        )
        response = self.client.get_bucket_intelligent_tiering_configuration(
            Bucket=self.bucket, Id=self.tiering_id
        )
        self._assert_equal(
            response.get('IntelligentTieringConfiguration', {}).get('Status'),
            'Disabled',
        )
        listed = self.client.list_bucket_intelligent_tiering_configurations(
            Bucket=self.bucket
        )
        ids = [
            item.get('Id')
            for item in listed.get('IntelligentTieringConfigurationList', [])
        ]
        self._assert_true(self.tiering_id in ids)
        return response

    def _metrics_round_trip(self, configuration):
        self.client.put_bucket_metrics_configuration(
            Bucket=self.bucket,
            Id=self.metrics_id,
            MetricsConfiguration=configuration,
        )
        response = self.client.get_bucket_metrics_configuration(
            Bucket=self.bucket, Id=self.metrics_id
        )
        self._assert_equal(
            response.get('MetricsConfiguration', {}).get('Id'),
            self.metrics_id,
        )
        listed = self.client.list_bucket_metrics_configurations(Bucket=self.bucket)
        ids = [item.get('Id') for item in listed.get('MetricsConfigurationList', [])]
        self._assert_true(self.metrics_id in ids)
        return response

    def _inventory_round_trip(self, configuration):
        self.client.put_bucket_inventory_configuration(
            Bucket=self.bucket,
            Id=self.inventory_id,
            InventoryConfiguration=configuration,
        )
        response = self.client.get_bucket_inventory_configuration(
            Bucket=self.bucket, Id=self.inventory_id
        )
        self._assert_equal(
            response.get('InventoryConfiguration', {}).get('IsEnabled'),
            False,
        )
        listed = self.client.list_bucket_inventory_configurations(Bucket=self.bucket)
        ids = [
            item.get('Id')
            for item in listed.get('InventoryConfigurationList', [])
        ]
        self._assert_true(self.inventory_id in ids)
        return response

    def _replication_round_trip(self, configuration):
        self.client.put_bucket_replication(
            Bucket=self.bucket,
            ReplicationConfiguration=configuration,
        )
        response = self.client.get_bucket_replication(Bucket=self.bucket)
        rules = response.get('ReplicationConfiguration', {}).get('Rules', [])
        self._assert_true(any(
            rule.get('ID') == 'api-matrix-disabled' for rule in rules
        ))
        return response

    def _policy_round_trip(self, policy):
        import json

        self.client.put_bucket_policy(Bucket=self.bucket, Policy=json.dumps(policy))
        response = self.client.get_bucket_policy(Bucket=self.bucket)
        self._assert_equal(json.loads(response['Policy']), policy)
        return response

    def _encryption_round_trip(self):
        configuration = {
            'Rules': [{
                'ApplyServerSideEncryptionByDefault': {'SSEAlgorithm': 'AES256'}
            }]
        }
        self.client.put_bucket_encryption(
            Bucket=self.bucket,
            ServerSideEncryptionConfiguration=configuration,
        )
        response = self.client.get_bucket_encryption(Bucket=self.bucket)
        actual = response['ServerSideEncryptionConfiguration']['Rules'][0]
        self._assert_equal(
            actual['ApplyServerSideEncryptionByDefault']['SSEAlgorithm'], 'AES256'
        )
        return response

    def _notification_round_trip(self):
        self.client.put_bucket_notification_configuration(
            Bucket=self.bucket, NotificationConfiguration={}
        )
        response = self.client.get_bucket_notification_configuration(Bucket=self.bucket)
        configured = {
            key: value for key, value in response.items()
            if key.endswith('Configurations') and value
        }
        self._assert_equal(configured, {})
        return response

    def _legacy_notification_round_trip(self):
        self.client.put_bucket_notification(
            Bucket=self.bucket,
            NotificationConfiguration={},
        )
        response = self.client.get_bucket_notification(Bucket=self.bucket)
        configured = {
            key: value for key, value in response.items()
            if key.endswith('Configuration') and value
        }
        self._assert_equal(configured, {})
        return response

    def _website_round_trip(self, configuration):
        self.client.put_bucket_website(
            Bucket=self.bucket,
            WebsiteConfiguration=configuration,
        )
        response = self.client.get_bucket_website(Bucket=self.bucket)
        self._assert_equal(response.get('IndexDocument'), configuration['IndexDocument'])
        self._assert_equal(response.get('ErrorDocument'), configuration['ErrorDocument'])
        return response

    def _logging_round_trip(self):
        self.client.put_bucket_logging(
            Bucket=self.bucket, BucketLoggingStatus={}
        )
        response = self.client.get_bucket_logging(Bucket=self.bucket)
        self._assert_true('LoggingEnabled' not in response)
        return response

    def _select_csv_round_trip(self, key, body):
        self.client.put_object(Bucket=self.bucket, Key=key, Body=body)
        self._assert_equal(
            self.client.head_object(Bucket=self.bucket, Key=key).get('ServerSideEncryption'),
            'AES256',
        )
        response = self.client.select_object_content(
            Bucket=self.bucket,
            Key=key,
            ExpressionType='SQL',
            Expression='SELECT * FROM S3Object',
            InputSerialization={
                'CSV': {'FileHeaderInfo': 'USE'},
                'CompressionType': 'NONE',
            },
            OutputSerialization={'CSV': {}},
        )
        records = b''.join(
            event['Records']['Payload']
            for event in response['Payload']
            if 'Records' in event
        )
        self._assert_true(b'1,Ada' in records and b'2,Lin' in records)
        return response

    def _select_invalid_sql(self, key):
        response = self.client.select_object_content(
            Bucket=self.bucket,
            Key=key,
            ExpressionType='SQL',
            Expression='SELECT FROM',
            InputSerialization={
                'CSV': {'FileHeaderInfo': 'USE'},
                'CompressionType': 'NONE',
            },
            OutputSerialization={'CSV': {}},
        )
        for event in response['Payload']:
            if 'Error' in event:
                raise ApiEventError(str(event['Error']))
        return response


def main():
    try:
        return CoreApiBoundaryMatrix().run()
    except (FileNotFoundError, ValueError) as exc:
        print(f'Configuration error: {exc}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
