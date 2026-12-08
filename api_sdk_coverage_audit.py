"""Audit test-source references against the installed Botocore S3 model.

AWS-only operations are excluded from generic S3 coverage, while configured
provider skips remain visible in the inventory without being treated as gaps.
"""
import ast
import re
import sys
from pathlib import Path

import botocore
import botocore.session


AWS_SPECIFIC_OPERATIONS = {
    # S3 Metadata tables/configuration APIs.
    'CreateBucketMetadataConfiguration',
    'CreateBucketMetadataTableConfiguration',
    'DeleteBucketMetadataConfiguration',
    'DeleteBucketMetadataTableConfiguration',
    'GetBucketMetadataConfiguration',
    'GetBucketMetadataTableConfiguration',
    'UpdateBucketMetadataInventoryTableConfiguration',
    'UpdateBucketMetadataJournalTableConfiguration',
    'UpdateBucketMetadataAnnotationTableConfiguration',
    # S3 object annotation APIs.
    'PutObjectAnnotation',
    'GetObjectAnnotation',
    'ListObjectAnnotations',
    'DeleteObjectAnnotation',
    # S3 Express One Zone directory bucket APIs.
    'CreateSession',
    'ListDirectoryBuckets',
    'RenameObject',
    # AWS-specific bucket ABAC, storage-class defaults, and KMS updates.
    'GetBucketAbac',
    'PutBucketAbac',
    'GetBucketDefaultStorageClass',
    'PutBucketDefaultStorageClass',
    'UpdateObjectEncryption',
    # S3 Object Lambda response API; it requires an Object Lambda invocation.
    'WriteGetObjectResponse',
}

# Actions excluded from live calls for the current provider run. Keep these in
# the SDK inventory so reports show them explicitly instead of treating them
# as missing coverage.
PROVIDER_SKIP_OPERATIONS = {
    'GetBucketAcl',
    'PutBucketAcl',
    'GetObjectAcl',
    'PutObjectAcl',
    'GetPublicAccessBlock',
    'PutPublicAccessBlock',
    'DeletePublicAccessBlock',
    'GetBucketAccelerateConfiguration',
    'PutBucketAccelerateConfiguration',
    'GetBucketAnalyticsConfiguration',
    'PutBucketAnalyticsConfiguration',
    'DeleteBucketAnalyticsConfiguration',
    'ListBucketAnalyticsConfigurations',
    'GetBucketMetricsConfiguration',
    'PutBucketMetricsConfiguration',
    'DeleteBucketMetricsConfiguration',
    'ListBucketMetricsConfigurations',
}
MIN_BOTOCORE_VERSION = (1, 44, 19)


def _snake_case(operation_name):
    return re.sub(r'(?<!^)(?=[A-Z])', '_', operation_name).lower()


def collect_audit():
    """Return a structured SDK inventory audit for CLI and HTML reporters."""
    installed_version = tuple(
        int(part) for part in re.findall(r'\d+', botocore.__version__)[:3]
    )
    if installed_version < MIN_BOTOCORE_VERSION:
        required = '.'.join(str(part) for part in MIN_BOTOCORE_VERSION)
        return {
            'exit_code': 2,
            'version': botocore.__version__,
            'error': (
                f'Botocore {botocore.__version__} is too old for the SDK baseline. '
                f'Install requirements.txt (Botocore {required} or newer).'
            ),
            'operations': [],
        }

    service_model = botocore.session.get_session().get_service_model('s3')
    sdk_operations = set(service_model.operation_names)
    if 'GetPart' not in sdk_operations:
        return {
            'exit_code': 2,
            'version': botocore.__version__,
            'error': 'Botocore S3 model is missing GetPart; install the pinned versions in requirements.txt.',
            'operations': [],
        }
    unknown_exclusions = (AWS_SPECIFIC_OPERATIONS | PROVIDER_SKIP_OPERATIONS) - sdk_operations
    if unknown_exclusions:
        return {
            'exit_code': 2,
            'version': botocore.__version__,
            'error': 'Configured exclusions are absent from this Botocore model: '
            + ', '.join(sorted(unknown_exclusions)),
            'operations': [],
        }

    source_root = Path(__file__).resolve().parent
    source_files = [
        path for path in source_root.glob('*.py')
        if path.name != Path(__file__).name
    ]
    source_calls = {}
    parse_errors = []
    for path in source_files:
        try:
            tree = ast.parse(path.read_text(encoding='utf-8', errors='ignore'))
        except SyntaxError as exc:
            parse_errors.append(f'{path.name}:{exc.lineno}: {exc.msg}')
            continue
        calls = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                method = node.func.attr
                calls[method] = calls.get(method, 0) + 1
        source_calls[path] = calls
    if parse_errors:
        return {
            'exit_code': 2,
            'version': botocore.__version__,
            'error': 'Could not audit files with syntax errors: ' + '; '.join(parse_errors),
            'operations': [],
        }

    in_scope = sdk_operations - AWS_SPECIFIC_OPERATIONS - PROVIDER_SKIP_OPERATIONS
    operations = []
    for operation in sorted(sdk_operations):
        if operation in AWS_SPECIFIC_OPERATIONS:
            status = 'AWS-specific excluded'
            locations = []
        elif operation in PROVIDER_SKIP_OPERATIONS:
            status = 'provider skip'
            locations = []
        else:
            method = _snake_case(operation)
            locations = [
                f'{path.name}:{calls[method]}'
                for path, calls in source_calls.items()
                if calls.get(method, 0)
            ]
            status = 'referenced' if locations else 'UNCOVERED'
        operations.append({
            'operation': operation,
            'status': status,
            'locations': locations,
        })

    uncovered = [item['operation'] for item in operations if item['status'] == 'UNCOVERED']
    return {
        'exit_code': 1 if uncovered else 0,
        'version': botocore.__version__,
        'total': len(sdk_operations),
        'in_scope': len(in_scope),
        'aws_specific_excluded': len(AWS_SPECIFIC_OPERATIONS),
        'provider_skips': len(PROVIDER_SKIP_OPERATIONS),
        'operations': operations,
        'uncovered': uncovered,
    }


def audit():
    report = collect_audit()
    if report.get('error'):
        print(report['error'], file=sys.stderr)
        return report['exit_code']
    print(
        f"Botocore S3 model: {report['total']} operations; "
        f"{report['in_scope']} in scope; "
        f"{report['aws_specific_excluded']} AWS-specific excluded; "
        f"{report['provider_skips']} provider skips."
    )
    for item in report['operations']:
        suffix = f" ({', '.join(item['locations'])})" if item['locations'] else ''
        print(f"{item['operation']}: {item['status']}{suffix}")
    if report.get('uncovered'):
        print('\nIn-scope operations missing a test-source call:', file=sys.stderr)
        print('\n'.join(report['uncovered']), file=sys.stderr)
    return report['exit_code']


if __name__ == '__main__':
    sys.exit(audit())
