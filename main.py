"""Main script to run S3 automation tests."""
import sys
import argparse
import subprocess
import json
import os
import uuid
from pathlib import Path
from urllib.parse import urlsplit

from api_sdk_coverage_audit import collect_audit
from botocore.exceptions import BotoCoreError, ClientError
from test_suite import S3TestSuite
from core_api_boundary_matrix import CoreApiBoundaryMatrix
from html_report import (
    functional_cases,
    matrix_cases,
    multipart_cases,
    object_lock_cases,
    write_html_report,
)


def configure_console_encoding():
    """Keep Unicode test status symbols printable in Windows consoles."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding='utf-8', errors='replace')
        except (AttributeError, OSError, ValueError):
            pass


def _read_json(path):
    try:
        return json.loads(Path(path).read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError):
        return None


def run_multipart_api_matrix(test_suite, results_path):
    """Run multipart coverage and return its structured result file."""
    matrix_path = Path(__file__).with_name('multipart_api_matrix.py')
    command = [
        sys.executable,
        str(matrix_path),
        '--provider',
        test_suite.config.provider,
        '--credentials-file',
        test_suite.config.credentials_file,
        '--results-json',
        str(results_path),
    ]
    print('\nRunning the multipart API matrix...')
    child_env = os.environ.copy()
    child_env['PYTHONUTF8'] = '1'
    completed = subprocess.run(command, check=False, env=child_env)
    return completed.returncode, _read_json(results_path)


def run_object_lock_matrix(test_suite, bucket, results_path, restricted_provider=None):
    """Run deep retention tests on the explicitly selected encrypted bucket."""
    matrix_path = Path(__file__).with_name('object_lock_matrix_test.py')
    command = [
        sys.executable,
        str(matrix_path),
        '--provider',
        test_suite.config.provider,
        '--credentials',
        test_suite.config.credentials_file,
        '--bucket',
        bucket,
        '--require-default-encryption',
        '--results-json',
        str(results_path),
    ]
    if restricted_provider:
        command.extend(['--restricted-provider', restricted_provider])
    print(f'\nRunning the Object Lock matrix on encrypted bucket {bucket}...')
    child_env = os.environ.copy()
    child_env['PYTHONUTF8'] = '1'
    completed = subprocess.run(command, check=False, env=child_env)
    return completed.returncode, _read_json(results_path)


def write_report(path, test_suite, cases, inventory, run_status=None):
    try:
        endpoint_host = urlsplit(test_suite.config.endpoint_url).hostname
    except ValueError:
        endpoint_host = 'invalid endpoint'
    report_path, counts = write_html_report(
        path,
        test_suite.config.provider,
        endpoint_host,
        cases,
        inventory,
        run_status=run_status,
    )
    print(f'HTML report: {report_path}')
    print(
        f"Report totals: {counts['passed']} passed, {counts['failed']} failed, "
        f"{counts['skipped']} skipped ({counts['total']} cases)."
    )
    return report_path


def add_runner_failure(cases, suite_name, message):
    cases.append({
        'suite': suite_name,
        'case': f'{suite_name} runner',
        'status': 'FAIL',
        'message': message,
        'detail': {'message': message},
    })


def complete_run(test_suite, cases, inventory, report_path, runner_failed=False):
    if inventory.get('exit_code', 0) != 0:
        details = inventory.get('error') or ', '.join(inventory.get('uncovered', []))
        add_runner_failure(cases, 'SDK inventory audit', details or 'Audit failed.')
        runner_failed = True
    failed = runner_failed or any(item.get('status') == 'FAIL' for item in cases)
    skipped = any(item.get('status') == 'SKIP' for item in cases)
    run_status = 'FAIL' if failed else ('COMPLETED WITH SKIPS' if skipped else 'PASS')
    write_report(report_path, test_suite, cases, inventory, run_status=run_status)
    return 1 if failed else 0


def has_current_s3_sdk(test_suite):
    """Avoid running a long suite with a Botocore model missing GetPart."""
    return 'GetPart' in test_suite.s3_ops.s3_client.meta.service_model.operation_names


def endpoint_preflight(test_suite):
    """Check transport/auth reachability without creating or changing a bucket."""
    probe_bucket = f'api-preflight-{uuid.uuid4().hex[:20]}'
    try:
        test_suite.s3_ops.s3_client.head_bucket(Bucket=probe_bucket)
    except ClientError as exc:
        response = exc.response
        status = response.get('ResponseMetadata', {}).get('HTTPStatusCode')
        code = response.get('Error', {}).get('Code', 'Unknown')
        return True, f'Endpoint responded with HTTP {status} ({code}); no bucket was created.'
    except BotoCoreError as exc:
        return False, f'{type(exc).__name__}: {exc}'
    except Exception as exc:
        return False, f'{type(exc).__name__}: {exc}'
    return True, 'Endpoint responded to HeadBucket; no bucket was created.'


def main():
    configure_console_encoding()
    parser = argparse.ArgumentParser(
        description='S3 API Automation Test Suite',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python main.py --all                              # Run all tests
  python main.py --api-matrix                       # Run core API limit/negative matrix
  python main.py --test create_bucket               # Run specific test
  python main.py --test put_bucket_tagging          # Run put_bucket_tagging test
  python main.py --test put_object                  # Run put_object test
  python main.py --test put_object_if_match         # Run put_object_if_match test (Conditional ETag match)
  python main.py --test put_object_if_not_match     # Run put_object_if_not_match test (Conditional ETag not match)
  python main.py --test copy_object_if_modified_since    # Run conditional COPY based on source modification time
  python main.py --test copy_object_if_unmodified_since  # Run conditional COPY based on source unmodified time
  python main.py --test get_object_if_modified_since     # Run conditional GET based on modification time
  python main.py --test get_object_if_unmodified_since   # Run conditional GET based on unmodified time
  python main.py --test copy_object_if_modified_since_failure    # Test COPY failure with modification time condition
  python main.py --test copy_object_if_unmodified_since_failure  # Test COPY failure with unmodified time condition
  python main.py --test get_object_if_modified_since_failure     # Test GET failure with modification time condition (304)
  python main.py --test get_object_if_unmodified_since_failure   # Test GET failure with unmodified time condition
  python main.py --test copy_object                 # Run copy_object test
  python main.py --test put_get_5mb_immediate       # Put 5MB and get immediately
  python main.py --test single_part_put_verify_md5_etag     # Test MD5/ETag validation for single part
  python main.py --test multipart_put_verify_md5_etag       # Test ETag validation for multipart
  python main.py --test multipart_100mb_checksum            # Test one-part 100MB multipart upload/download
  python main.py --test test_single_part_put_sse_verify_md5_etag  # Test SSE with MD5/ETag validation

BUCKET LEVEL OPERATIONS:
  - create_bucket, delete_bucket, head_bucket
  - get_bucket_location
  - put_bucket_acl, get_bucket_acl
  - put_bucket_tagging, get_bucket_tagging, delete_bucket_tagging
  - put_bucket_cors, get_bucket_cors, delete_bucket_cors
  - enable_bucket_versioning, get_bucket_versioning, suspend_bucket_versioning
  - put_public_access_block, get_public_access_block
  - put_bucket_policy, get_bucket_policy, delete_bucket_policy

OBJECT LEVEL OPERATIONS:
  - put_object, get_object, head_object, delete_object, delete_objects
  - put_object_if_match (Put only if ETag matches)
  - put_object_if_not_match (Put only if ETag does not match)
  - copy_object
  - list_objects, list_object_versions
  - put_object_acl, get_object_acl
  - put_object_tagging, get_object_tagging, delete_object_tagging
  - initiate_multipart_upload, list_multipart_uploads

LARGE FILE OPERATIONS:
  - put_object_5mb (Upload 5MB file)
  - get_object_5mb (Download 5MB file)
  - put_get_5mb_immediate (Upload and download 5MB immediately)
  - put_delete_5mb_immediate (Upload 5MB and delete immediately)
  - put_get_1kb_immediate (Upload 1KB and download immediately)
  - put_delete_1kb_immediate (Upload 1KB and delete immediately)
  - put_object_50mb (Upload 50MB file)
  - get_object_50mb_multipart (Download 50MB with 10MB parts)
  - put_get_50mb_multipart_immediate (Upload 50MB and download immediately with 10MB parts)

OBJECT LOCK OPERATIONS:
  - create_bucket_with_object_lock (Create bucket with WORM protection)
  - get_object_lock_configuration (Get Object Lock configuration)
  - put_object_lock_configuration (Set default retention)
  - put_object_retention (Set retention on specific object)
  - get_object_retention (Get object retention status)
  - put_object_legal_hold (Place legal hold on object)
  - get_object_legal_hold (Get legal hold status)

SSE (SERVER-SIDE ENCRYPTION) OPERATIONS:
  - put_bucket_encryption (Enable AES256 encryption on bucket)
  - get_bucket_encryption (Get bucket encryption configuration)
  - put_object_with_sse (Upload object with encryption)
  - get_object_with_sse (Download encrypted object)
  - delete_bucket_encryption (Remove bucket encryption)

MD5/ETAG VERIFICATION OPERATIONS:
  - single_part_put_verify_md5_etag (Single part PUT with MD5/ETag validation)
  - multipart_put_verify_md5_etag (Multipart PUT with ETag validation)
  - multipart_100mb_checksum (One-part 100MB multipart upload/download checksum validation)
  - test_single_part_put_sse_verify_md5_etag (Single part PUT with SSE and MD5/ETag validation)
  - multipart_put_sse_verify_md5_etag (Multipart PUT with SSE and ETag validation)

LIFECYCLE RULES OPERATIONS:
  - put_bucket_lifecycle_configuration (Set lifecycle rules)
  - get_bucket_lifecycle_configuration (Get lifecycle rules)
  - delete_bucket_lifecycle_configuration (Delete lifecycle rules)
        """
    )
    
    parser.add_argument(
        '--all',
        action='store_true',
        help='Run functional tests and API matrices, then write an HTML report'
    )

    parser.add_argument(
        '--api-matrix',
        action='store_true',
        help='Run core API negative and boundary cases in a disposable bucket'
    )

    parser.add_argument(
        '--report',
        default='reports/s3_api_test_report.html',
        help='HTML report output path (default: reports/s3_api_test_report.html)',
    )

    parser.add_argument(
        '--object-lock-bucket',
        help=(
            'Also run the deep retention matrix on this existing Object Lock bucket; '
            'it must have default encryption enabled and may retain COMPLIANCE versions'
        ),
    )

    parser.add_argument(
        '--object-lock-restricted-provider',
        help='Optional provider without s3:BypassGovernanceRetention for IAM-denial cases',
    )
    
    parser.add_argument(
        '--test',
        type=str,
        help='Run a specific test'
    )
    
    args = parser.parse_args()
    
    # Initialize test suite
    test_suite = S3TestSuite()
    report_path = Path(args.report).resolve()
    cases = []
    try:
        inventory = collect_audit()
    except Exception as exc:
        inventory = {
            'exit_code': 2,
            'version': 'unknown',
            'error': f'{type(exc).__name__}: {exc}',
            'operations': [],
        }
    
    # Run tests based on arguments
    if args.all:
        if not has_current_s3_sdk(test_suite):
            message = (
                'The full suite requires the current S3 SDK model with GetPart; '
                'install the pinned versions in requirements.txt.'
            )
            print(message)
            add_runner_failure(cases, 'Preflight', message)
            write_report(report_path, test_suite, cases, inventory, run_status='FAIL')
            sys.exit(2)

        endpoint_ok, endpoint_detail = endpoint_preflight(test_suite)
        if not endpoint_ok:
            cases.append({
                'suite': 'Endpoint preflight',
                'case': 'S3 endpoint connectivity',
                'status': 'FAIL',
                'message': endpoint_detail,
                'detail': {'probe': 'HeadBucket on a random nonexistent name'},
            })
            for suite_name in (
                'Functional suite',
                'Core API boundary matrix',
                'Multipart matrix',
            ):
                cases.append({
                    'suite': suite_name,
                    'case': 'Not started: endpoint preflight failed',
                    'status': 'SKIP',
                    'message': endpoint_detail,
                    'detail': {},
                })
            if args.object_lock_bucket:
                cases.append({
                    'suite': 'Object Lock matrix',
                    'case': 'Not started: endpoint preflight failed',
                    'status': 'SKIP',
                    'message': endpoint_detail,
                    'detail': {},
                })
            sys.exit(complete_run(test_suite, cases, inventory, report_path))

        runner_failed = False
        try:
            functional_ok = test_suite.run_all_tests()
            cases.extend(functional_cases(test_suite.test_results))
            if not functional_ok and not any(
                item.get('status') == 'FAIL' for item in cases
                if item.get('suite') == 'Functional suite'
            ):
                add_runner_failure(
                    cases,
                    'Functional suite',
                    'Functional runner returned failure without a recorded failed case.',
                )
                runner_failed = True
        except Exception as exc:
            cases.extend(functional_cases(test_suite.test_results))
            add_runner_failure(cases, 'Functional suite', f'{type(exc).__name__}: {exc}')
            runner_failed = True

        core_matrix = CoreApiBoundaryMatrix(test_suite.config)
        try:
            boundary_status = core_matrix.run()
            cases.extend(matrix_cases('Core API boundary matrix', core_matrix.results))
            if boundary_status != 0 and not any(
                item.get('status') == 'FAIL' for item in cases
                if item.get('suite') == 'Core API boundary matrix'
            ):
                add_runner_failure(
                    cases,
                    'Core API boundary matrix',
                    f'Runner returned exit status {boundary_status}.',
                )
                runner_failed = True
        except Exception as exc:
            cases.extend(matrix_cases('Core API boundary matrix', core_matrix.results))
            add_runner_failure(cases, 'Core API boundary matrix', f'{type(exc).__name__}: {exc}')
            runner_failed = True

        multipart_results_path = report_path.parent / f'.multipart-{uuid.uuid4().hex}.json'
        try:
            multipart_status, multipart_payload = run_multipart_api_matrix(
                test_suite, multipart_results_path
            )
            if multipart_payload is not None:
                cases.extend(multipart_cases(multipart_payload))
            else:
                add_runner_failure(
                    cases,
                    'Multipart matrix',
                    'Runner did not produce structured results.',
                )
            if multipart_status != 0 and not any(
                item.get('status') == 'FAIL' for item in cases
                if item.get('suite') == 'Multipart matrix'
            ):
                add_runner_failure(
                    cases,
                    'Multipart matrix',
                    f'Runner returned exit status {multipart_status}.',
                )
                runner_failed = True
        except Exception as exc:
            add_runner_failure(cases, 'Multipart matrix', f'{type(exc).__name__}: {exc}')
            runner_failed = True
        finally:
            try:
                multipart_results_path.unlink(missing_ok=True)
            except OSError:
                pass

        if args.object_lock_bucket:
            lock_results_path = report_path.parent / f'.object-lock-{uuid.uuid4().hex}.json'
            try:
                lock_status, lock_payload = run_object_lock_matrix(
                    test_suite,
                    args.object_lock_bucket,
                    lock_results_path,
                    args.object_lock_restricted_provider,
                )
                if lock_payload is not None:
                    cases.extend(object_lock_cases(lock_payload))
                else:
                    add_runner_failure(
                        cases,
                        'Object Lock matrix',
                        'Runner did not produce structured results.',
                    )
                if lock_status != 0 and not any(
                    item.get('status') == 'FAIL' for item in cases
                    if item.get('suite') == 'Object Lock matrix'
                ):
                    add_runner_failure(
                        cases,
                        'Object Lock matrix',
                        f'Runner returned exit status {lock_status}.',
                    )
                    runner_failed = True
            except Exception as exc:
                add_runner_failure(cases, 'Object Lock matrix', f'{type(exc).__name__}: {exc}')
                runner_failed = True
            finally:
                try:
                    lock_results_path.unlink(missing_ok=True)
                except OSError:
                    pass
        else:
            cases.append({
                'suite': 'Object Lock matrix',
                'case': 'Deep retention extension/reduction matrix',
                'status': 'SKIP',
                'message': (
                    'Pass --object-lock-bucket with an encrypted Object Lock bucket to run it. '
                    'COMPLIANCE versions can remain until retention expires.'
                ),
                'detail': {},
            })

        sys.exit(complete_run(test_suite, cases, inventory, report_path, runner_failed))
    elif args.api_matrix:
        matrix = CoreApiBoundaryMatrix(test_suite.config)
        try:
            matrix_status = matrix.run()
            cases.extend(matrix_cases('Core API boundary matrix', matrix.results))
            if matrix_status != 0 and not any(item.get('status') == 'FAIL' for item in cases):
                add_runner_failure(cases, 'Core API boundary matrix', f'Runner returned exit status {matrix_status}.')
            sys.exit(complete_run(test_suite, cases, inventory, report_path, matrix_status != 0))
        except Exception as exc:
            add_runner_failure(cases, 'Core API boundary matrix', f'{type(exc).__name__}: {exc}')
            sys.exit(complete_run(test_suite, cases, inventory, report_path, True))
    elif args.test:
        test_suite.run_specific_test(args.test)
        cases.extend(functional_cases(test_suite.test_results))
        sys.exit(complete_run(test_suite, cases, inventory, report_path))
    else:
        print("Error: Please specify --all or --test <test_name>")
        parser.print_help()
        sys.exit(1)


if __name__ == '__main__':
    main()
