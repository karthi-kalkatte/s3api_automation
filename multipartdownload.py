import boto3
import os
import time
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from botocore.exceptions import ClientError, NoCredentialsError, EndpointConnectionError
from botocore.config import Config

class S3MultipartDownloader:
    def __init__(self, endpoint_url, access_key, secret_key, region, debug=False):
        """Initialize S3 client with custom endpoint."""
        self.debug = debug
        self.endpoint_url = endpoint_url
        
        # Configure boto3 logging if debug is enabled
        if debug:
            logging.basicConfig(level=logging.DEBUG)
            boto3.set_stream_logger('boto3.resources', logging.DEBUG)
            boto3.set_stream_logger('botocore', logging.DEBUG)
        
        # Configure retry and timeout settings
        config = Config(
            retries={'max_attempts': 3, 'mode': 'adaptive'},
            read_timeout=60,
            connect_timeout=10
        )
        
        self.s3_client = boto3.client(
            's3',
            endpoint_url=f'https://{endpoint_url}',
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
            config=config
        )
        
        if debug:
            print(f"\n🔧 Debug: S3 client initialized")
            print(f"   - Endpoint: https://{endpoint_url}")
            print(f"   - Region: {region}")
            print(f"   - Access Key: {access_key[:8]}...")
        
    def get_object_info(self, bucket_name, object_key):
        """Get object information including size."""
        try:
            if self.debug:
                print(f"\n🔧 Debug: Getting object info for '{object_key}' in bucket '{bucket_name}'")
            
            response = self.s3_client.head_object(Bucket=bucket_name, Key=object_key)
            
            if self.debug:
                print(f"🔧 Debug: Object info retrieved successfully")
                print(f"   - Size: {response['ContentLength']:,} bytes")
                print(f"   - ETag: {response.get('ETag', 'N/A')}")
            
            return {
                'size': response['ContentLength'],
                'last_modified': response['LastModified'],
                'etag': response.get('ETag', '').strip('"'),
                'content_type': response.get('ContentType', 'binary/octet-stream')
            }
        except ClientError as e:
            self._handle_s3_error(e, f"getting object info for '{object_key}' in bucket '{bucket_name}'")
        except EndpointConnectionError as e:
            raise Exception(f"❌ Connection Error: Cannot connect to endpoint 'https://{self.endpoint_url}'\n" +
                          f"   Please check if the endpoint URL is correct and accessible.")
        except Exception as e:
            raise Exception(f"❌ Unexpected error getting object info: {e}")
    
    def download_part(self, bucket_name, object_key, start_byte, end_byte, part_number, temp_dir):
        """Download a specific part of the object."""
        try:
            range_header = f'bytes={start_byte}-{end_byte}'
            
            response = self.s3_client.get_object(
                Bucket=bucket_name,
                Key=object_key,
                Range=range_header
            )
            
            part_filename = os.path.join(temp_dir, f'part_{part_number:04d}')
            
            with open(part_filename, 'wb') as f:
                for chunk in response['Body'].iter_chunks(chunk_size=8192):
                    f.write(chunk)
            
            actual_size = os.path.getsize(part_filename)
            expected_size = end_byte - start_byte + 1
            
            print(f"Part {part_number}: Downloaded {actual_size} bytes (Expected: {expected_size})")
            
            return {
                'part_number': part_number,
                'filename': part_filename,
                'size': actual_size,
                'start_byte': start_byte,
                'end_byte': end_byte
            }
            
        except ClientError as e:
            self._handle_s3_error(e, f"downloading part {part_number}")
        except Exception as e:
            raise Exception(f"❌ Unexpected error downloading part {part_number}: {e}")
    
    def combine_parts(self, parts, output_filename):
        """Combine downloaded parts into final file."""
        print(f"\nCombining {len(parts)} parts into '{output_filename}'...")
        
        # Sort parts by part number
        parts.sort(key=lambda x: x['part_number'])
        
        with open(output_filename, 'wb') as output_file:
            for part in parts:
                with open(part['filename'], 'rb') as part_file:
                    while True:
                        chunk = part_file.read(8192)
                        if not chunk:
                            break
                        output_file.write(chunk)
                
                # Clean up temporary part file
                os.remove(part['filename'])
        
        print(f"Successfully combined parts into '{output_filename}'")
    
    def download_multipart(self, bucket_name, object_key, part_size_mb=10, max_workers=5, output_filename=None):
        """Download object using multipart download."""
        try:
            # Get object information
            print(f"Getting object information for '{object_key}' in bucket '{bucket_name}'...")
            obj_info = self.get_object_info(bucket_name, object_key)
            
            total_size = obj_info['size']
            print(f"Object size: {total_size:,} bytes ({total_size / (1024**2):.2f} MB)")
            print(f"Last modified: {obj_info['last_modified']}")
            print(f"Content type: {obj_info['content_type']}")
            
            # Set output filename if not provided
            if not output_filename:
                output_filename = os.path.basename(object_key)
                if not output_filename:
                    output_filename = "downloaded_file"
            
            # Calculate parts
            part_size_bytes = part_size_mb * 1024 * 1024
            total_parts = (total_size + part_size_bytes - 1) // part_size_bytes
            
            print(f"\nDownload plan:")
            print(f"- Part size: {part_size_mb} MB ({part_size_bytes:,} bytes)")
            print(f"- Total parts: {total_parts}")
            print(f"- Max concurrent workers: {max_workers}")
            print(f"- Output file: {output_filename}")
            
            # Create temporary directory for parts
            temp_dir = f"temp_parts_{int(time.time())}"
            os.makedirs(temp_dir, exist_ok=True)
            
            # Create download tasks
            download_tasks = []
            for i in range(total_parts):
                start_byte = i * part_size_bytes
                end_byte = min(start_byte + part_size_bytes - 1, total_size - 1)
                
                download_tasks.append({
                    'part_number': i + 1,
                    'start_byte': start_byte,
                    'end_byte': end_byte
                })
            
            # Download parts concurrently
            print(f"\nStarting multipart download...")
            start_time = time.time()
            completed_parts = []
            
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                # Submit all download tasks
                future_to_task = {
                    executor.submit(
                        self.download_part,
                        bucket_name,
                        object_key,
                        task['start_byte'],
                        task['end_byte'],
                        task['part_number'],
                        temp_dir
                    ): task for task in download_tasks
                }
                
                # Process completed downloads
                for future in as_completed(future_to_task):
                    try:
                        part_result = future.result()
                        completed_parts.append(part_result)
                        
                        progress = len(completed_parts) / total_parts * 100
                        print(f"Progress: {progress:.1f}% ({len(completed_parts)}/{total_parts} parts)")
                        
                    except Exception as e:
                        task = future_to_task[future]
                        print(f"ERROR: Part {task['part_number']} failed: {e}")
                        raise
            
            # Combine parts
            if len(completed_parts) == total_parts:
                self.combine_parts(completed_parts, output_filename)
                
                # Clean up temporary directory
                os.rmdir(temp_dir)
                
                # Calculate download statistics
                end_time = time.time()
                download_time = end_time - start_time
                download_speed = total_size / download_time / (1024**2)  # MB/s
                
                print(f"\n✅ Download completed successfully!")
                print(f"- File: {output_filename}")
                print(f"- Size: {total_size:,} bytes ({total_size / (1024**2):.2f} MB)")
                print(f"- Time: {download_time:.2f} seconds")
                print(f"- Speed: {download_speed:.2f} MB/s")
                
                # Verify file size
                if os.path.exists(output_filename):
                    actual_size = os.path.getsize(output_filename)
                    if actual_size == total_size:
                        print(f"✅ File size verification passed!")
                    else:
                        print(f"❌ File size mismatch! Expected: {total_size}, Actual: {actual_size}")
                
            else:
                raise Exception(f"Download incomplete: {len(completed_parts)}/{total_parts} parts completed")
                
        except Exception as e:
            # Clean up on error
            if 'temp_dir' in locals() and os.path.exists(temp_dir):
                try:
                    for f in os.listdir(temp_dir):
                        os.remove(os.path.join(temp_dir, f))
                    os.rmdir(temp_dir)
                except:
                    pass
            raise e
    
    def _handle_s3_error(self, error, operation):
        """Handle S3-specific errors with detailed messages."""
        error_code = error.response.get('Error', {}).get('Code', 'Unknown')
        error_message = error.response.get('Error', {}).get('Message', str(error))
        http_status = error.response.get('ResponseMetadata', {}).get('HTTPStatusCode', 'Unknown')
        
        print(f"\n❌ S3 Error Details:")
        print(f"   - Operation: {operation}")
        print(f"   - HTTP Status: {http_status}")
        print(f"   - Error Code: {error_code}")
        print(f"   - Message: {error_message}")
        
        # Provide specific guidance based on error type
        if error_code == 'NoSuchBucket':
            raise Exception(f"❌ Bucket Not Found: The bucket does not exist.\n" +
                          f"   Please verify the bucket name is correct.")
        
        elif error_code == 'NoSuchKey':
            raise Exception(f"❌ Object Not Found: The specified object does not exist.\n" +
                          f"   Please verify the object key/path is correct.")
        
        elif error_code == 'AccessDenied':
            raise Exception(f"❌ Access Denied: You don't have permission to access this resource.\n" +
                          f"   Please check your credentials and permissions.")
        
        elif error_code == 'InvalidAccessKeyId':
            raise Exception(f"❌ Invalid Access Key: The access key ID is not valid.\n" +
                          f"   Please verify your access key ID is correct.")
        
        elif error_code == 'SignatureDoesNotMatch':
            raise Exception(f"❌ Invalid Secret Key: The secret access key is incorrect.\n" +
                          f"   Please verify your secret access key is correct.")
        
        elif error_code == 'RequestTimeTooSkewed':
            raise Exception(f"❌ Time Sync Error: Your system clock is too far off.\n" +
                          f"   Please synchronize your system clock and try again.")
        
        elif error_code == 'InvalidBucketName':
            raise Exception(f"❌ Invalid Bucket Name: The bucket name format is invalid.\n" +
                          f"   Bucket names must follow S3 naming conventions.")
        
        elif http_status == 404:
            raise Exception(f"❌ Not Found (404): The requested resource was not found.\n" +
                          f"   Please check if the bucket and object exist.")
        
        elif http_status == 403:
            raise Exception(f"❌ Forbidden (403): Access to this resource is forbidden.\n" +
                          f"   Please check your credentials and permissions.")
        
        elif http_status == 500 or http_status >= 500:
            raise Exception(f"❌ Server Error ({http_status}): The S3 service is experiencing issues.\n" +
                          f"   Please try again later.")
        
        else:
            raise Exception(f"❌ S3 Error ({error_code}): {error_message}")
    
    def test_connection(self, bucket_name):
        """Test S3 connection and list objects in bucket."""
        try:
            print(f"\n🔧 Testing S3 connection...")
            print(f"   - Endpoint: https://{self.endpoint_url}")
            print(f"   - Bucket: {bucket_name}")
            
            # Try to list objects in bucket (limited to 5 for testing)
            response = self.s3_client.list_objects_v2(
                Bucket=bucket_name,
                MaxKeys=5
            )
            
            print(f"✅ Connection successful!")
            
            if 'Contents' in response:
                print(f"   - Found {len(response['Contents'])} objects (showing first 5):")
                for obj in response['Contents']:
                    size_mb = obj['Size'] / (1024**2)
                    print(f"     • {obj['Key']} ({size_mb:.2f} MB)")
            else:
                print(f"   - Bucket is empty or no objects found")
            
            return True
            
        except ClientError as e:
            print(f"❌ Connection test failed:")
            self._handle_s3_error(e, f"testing connection to bucket '{bucket_name}'")
            return False
        except Exception as e:
            print(f"❌ Connection test failed: {e}")
            return False

def get_user_input():
    """Get user input for download parameters."""
    print("=== S3 Multipart Download Tool ===\n")
        # Ask for debug mode
    debug_input = input("Enable debug mode? (y/n, default: n): ").strip().lower()
    debug_mode = debug_input == 'y'
        # Get bucket name
    while True:
        bucket_name = input("Enter bucket name: ").strip()
        if bucket_name:
            break
        print("Bucket name cannot be empty!")
    
    # Get object key
    while True:
        object_key = input("Enter object key (file path in bucket): ").strip()
        if object_key:
            break
        print("Object key cannot be empty!")
    
    # Get part size
    while True:
        try:
            part_size = int(input("Enter part size in MB (default: 10): ").strip() or "10")
            if part_size > 0:
                break
            print("Part size must be greater than 0!")
        except ValueError:
            print("Please enter a valid number for part size!")
    
    # Optional: Get max workers
    while True:
        try:
            max_workers = int(input("Enter max concurrent workers (default: 5): ").strip() or "5")
            if 1 <= max_workers <= 20:
                break
            print("Max workers must be between 1 and 20!")
        except ValueError:
            print("Please enter a valid number for max workers!")
    
    # Optional: Custom output filename
    output_filename = input("Enter output filename (leave empty for auto): ").strip()
    if not output_filename:
        output_filename = None
    
    return bucket_name, object_key, part_size, max_workers, output_filename, debug_mode

def main():
    """Main function."""
    # S3-compatible endpoint configuration
    ENDPOINT_URL = "s3.us-or.edgedrive.com"
    REGION = "us-or"
    ACCESS_KEY = "Z7lwx3jOvnlCE1FSr2MX"
    SECRET_KEY = "QHqP4usPfZI5Fz0p4IDIGklpZ2Oy36VLiI2Nas6c"
    
    try:
        # Get user input
        bucket_name, object_key, part_size, max_workers, output_filename, debug_mode = get_user_input()
        
        print(f"\n=== Download Configuration ===")
        print(f"Endpoint: {ENDPOINT_URL}")
        print(f"Region: {REGION}")
        print(f"Bucket: {bucket_name}")
        print(f"Object Key: {object_key}")
        print(f"Part Size: {part_size} MB")
        print(f"Max Workers: {max_workers}")
        print(f"Output File: {output_filename or 'Auto-generated'}")
        
        # Confirm before starting
        confirm = input("\nProceed with download? (y/n): ").strip().lower()
        if confirm != 'y':
            print("Download cancelled.")
            return
        
        # Initialize downloader
        downloader = S3MultipartDownloader(
            endpoint_url=ENDPOINT_URL,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            region=REGION,
            debug=debug_mode
        )
        
        # Test connection first
        if debug_mode:
            if not downloader.test_connection(bucket_name):
                return
        
        # Start download
        downloader.download_multipart(
            bucket_name=bucket_name,
            object_key=object_key,
            part_size_mb=part_size,
            max_workers=max_workers,
            output_filename=output_filename
        )
        
    except KeyboardInterrupt:
        print("\n\nDownload cancelled by user.")
    except Exception as e:
        print(f"\n❌ Error: {e}")

if __name__ == "__main__":
    main()
