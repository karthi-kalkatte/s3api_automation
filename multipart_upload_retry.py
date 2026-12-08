import boto3
import os
import time
import json
import hashlib
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from botocore.exceptions import ClientError, NoCredentialsError, EndpointConnectionError
from botocore.config import Config

class S3MultipartUploadRetry:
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

    def generate_test_file(self, filename, size_mb):
        """Generate a test file with specified size."""
        print(f"\n📄 Generating test file '{filename}' ({size_mb} MB)...")
        
        size_bytes = size_mb * 1024 * 1024
        chunk_size = 1024 * 1024  # 1MB chunks
        
        start_time = time.time()
        with open(filename, 'wb') as f:
            written = 0
            chunk_data = b'A' * chunk_size  # Use 'A' for consistent data
            
            while written < size_bytes:
                remaining = size_bytes - written
                if remaining < chunk_size:
                    chunk_data = b'A' * remaining
                
                f.write(chunk_data)
                written += len(chunk_data)
                
                # Show progress every 10MB
                if written % (10 * 1024 * 1024) == 0:
                    progress = (written / size_bytes) * 100
                    print(f"   Progress: {progress:.1f}% ({written // (1024*1024)} MB)")
        
        end_time = time.time()
        generation_time = end_time - start_time
        
        print(f"✅ Test file generated successfully!")
        print(f"   - File: {filename}")
        print(f"   - Size: {size_bytes:,} bytes ({size_mb} MB)")
        print(f"   - Time: {generation_time:.2f} seconds")
        
        return filename

    def save_upload_state(self, upload_id, bucket, key, parts, filename="upload_state.json"):
        """Save upload state to resume later."""
        state = {
            'upload_id': upload_id,
            'bucket': bucket,
            'key': key,
            'parts': parts,
            'timestamp': time.time()
        }
        
        with open(filename, 'w') as f:
            json.dump(state, f, indent=2)
        
        print(f"💾 Upload state saved to {filename}")

    def load_upload_state(self, filename="upload_state.json"):
        """Load upload state to continue upload."""
        try:
            with open(filename, 'r') as f:
                state = json.load(f)
            
            print(f"📂 Loaded upload state from {filename}")
            print(f"   - Upload ID: {state['upload_id']}")
            print(f"   - Bucket: {state['bucket']}")
            print(f"   - Key: {state['key']}")
            print(f"   - Parts: {len(state['parts'])}")
            
            return state
        except FileNotFoundError:
            print(f"❌ Upload state file '{filename}' not found")
            return None
        except Exception as e:
            print(f"❌ Error loading upload state: {e}")
            return None

    def upload_part_with_retry(self, file_path, bucket, key, upload_id, part_number, start_pos, part_size, max_retries=3, retry_strategy='specific'):
        """Upload a single part with retry logic."""
        last_etag = None
        
        for attempt in range(max_retries):
            try:
                if self.debug or attempt > 0:
                    print(f"🔧 Uploading part {part_number}, attempt {attempt + 1}/{max_retries}")
                
                with open(file_path, 'rb') as f:
                    f.seek(start_pos)
                    data = f.read(part_size)
                
                response = self.s3_client.upload_part(
                    Bucket=bucket,
                    Key=key,
                    PartNumber=part_number,
                    UploadId=upload_id,
                    Body=data
                )
                
                etag = response['ETag']
                actual_size = len(data)
                
                # Show attempt info if retrying or debug mode
                if attempt > 0:
                    print(f"✅ Part {part_number} retry {attempt + 1}: {actual_size:,} bytes uploaded (ETag: {etag[:10]}...)")
                else:
                    print(f"✅ Part {part_number}: {actual_size:,} bytes uploaded (ETag: {etag[:10]}...)")
                
                last_etag = etag
                
                # If this is the last attempt, return the result
                if attempt == max_retries - 1:
                    return {
                        'PartNumber': part_number,
                        'ETag': etag,
                        'Size': actual_size,
                        'StartPos': start_pos
                    }
                
                # Continue to next retry even if successful (for testing retry mechanism)
                if attempt < max_retries - 1:
                    print(f"🔄 Part {part_number}: Retrying as configured ({attempt + 2}/{max_retries})...")
                    time.sleep(1)  # Brief pause between retries
                
            except ClientError as e:
                print(f"❌ Part {part_number} attempt {attempt + 1} failed: {e}")
                if attempt == max_retries - 1:
                    raise Exception(f"Part {part_number} failed after {max_retries} attempts")
                time.sleep(2 ** attempt)  # Exponential backoff
            except Exception as e:
                print(f"❌ Part {part_number} unexpected error: {e}")
                if attempt == max_retries - 1:
                    raise Exception(f"Part {part_number} failed after {max_retries} attempts")
                time.sleep(2 ** attempt)
        
        # This should not be reached, but just in case
        return {
            'PartNumber': part_number,
            'ETag': last_etag,
            'Size': len(data),
            'StartPos': start_pos
        }

    def start_multipart_upload(self, bucket, key, file_path, part_size_mb=10, max_workers=3, continue_upload=False, retry_config=None):
        """Start multipart upload with retry and continuation support."""
        
        # Default retry configuration
        if retry_config is None:
            retry_config = {
                'max_retries': 3,
                'strategy': 'specific'  # 'specific' or 'all'
            }
        
        upload_state = None
        upload_id = None
        completed_parts = []
        
        # Check if continuing previous upload
        if continue_upload:
            upload_state = self.load_upload_state()
            if upload_state:
                upload_id = upload_state['upload_id']
                completed_parts = upload_state.get('parts', [])
                print(f"🔄 Continuing upload with {len(completed_parts)} completed parts")
                print(f"   - Upload ID: {upload_id}")
        
        # Get file info
        if not os.path.exists(file_path):
            raise Exception(f"File '{file_path}' not found")
        
        file_size = os.path.getsize(file_path)
        part_size_bytes = part_size_mb * 1024 * 1024
        total_parts = (file_size + part_size_bytes - 1) // part_size_bytes
        
        print(f"\n📤 Upload Configuration:")
        print(f"   - File: {file_path}")
        print(f"   - Size: {file_size:,} bytes ({file_size / (1024**2):.2f} MB)")
        print(f"   - Part Size: {part_size_mb} MB")
        print(f"   - Total Parts: {total_parts}")
        print(f"   - Max Workers: {max_workers}")
        print(f"   - Upload ID: {upload_id}")
        print(f"   - Retry Strategy: {retry_config['strategy']} parts")
        print(f"   - Max Retries: {retry_config['max_retries']} per part")
        
        # Start new upload if not continuing
        if not upload_id:
            try:
                response = self.s3_client.create_multipart_upload(
                    Bucket=bucket,
                    Key=key
                )
                upload_id = response['UploadId']
                print(f"🚀 Started multipart upload: {upload_id}")
            except ClientError as e:
                raise Exception(f"Failed to start multipart upload: {e}")
        
        # Create upload tasks
        upload_tasks = []
        completed_part_numbers = {part['PartNumber'] for part in completed_parts}
        
        for i in range(total_parts):
            part_number = i + 1
            if part_number in completed_part_numbers:
                print(f"⏭️  Part {part_number}: Already completed, skipping")
                continue
            
            start_pos = i * part_size_bytes
            current_part_size = min(part_size_bytes, file_size - start_pos)
            
            upload_tasks.append({
                'part_number': part_number,
                'start_pos': start_pos,
                'part_size': current_part_size
            })
        
        if not upload_tasks:
            print("✅ All parts already completed!")
        else:
            print(f"\n📤 Starting upload of {len(upload_tasks)} remaining parts...")
            
            # Upload parts concurrently
            start_time = time.time()
            new_parts = []
            
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                # Submit upload tasks
                future_to_task = {
                    executor.submit(
                        self.upload_part_with_retry,
                        file_path,
                        bucket,
                        key,
                        upload_id,
                        task['part_number'],
                        task['start_pos'],
                        task['part_size'],
                        retry_config['max_retries'],
                        retry_config['strategy']
                    ): task for task in upload_tasks
                }
                
                # Process completed uploads
                for future in as_completed(future_to_task):
                    try:
                        part_result = future.result()
                        new_parts.append(part_result)
                        
                        all_completed = len(completed_parts) + len(new_parts)
                        progress = all_completed / total_parts * 100
                        print(f"Progress: {progress:.1f}% ({all_completed}/{total_parts} parts)")
                        
                        # Save state periodically
                        if len(new_parts) % 5 == 0:  # Save every 5 parts
                            current_parts = completed_parts + new_parts
                            self.save_upload_state(upload_id, bucket, key, current_parts)
                        
                    except Exception as e:
                        task = future_to_task[future]
                        failed_part = task['part_number']
                        print(f"❌ Part {failed_part} failed: {e}")
                        
                        # Save current state
                        current_parts = completed_parts + new_parts
                        self.save_upload_state(upload_id, bucket, key, current_parts)
                        
                        print(f"\n💡 Upload interrupted. What would you like to do?")
                        print(f"1. Retry failed part ({failed_part}) immediately")
                        print(f"2. Retry all remaining parts")
                        print(f"3. Exit and save state for later")
                        
                        while True:
                            try:
                                choice = input("\nEnter choice (1-3): ").strip()
                                if choice in ['1', '2', '3']:
                                    break
                                print("Please enter 1, 2, or 3!")
                            except KeyboardInterrupt:
                                print("\n🛑 Operation cancelled.")
                                return False
                        
                        if choice == '1':
                            # Retry just the failed part
                            print(f"\n🔄 Retrying part {failed_part}...")
                            try:
                                retry_result = self.upload_part_with_retry(
                                    file_path, bucket, key, upload_id, 
                                    task['part_number'], task['start_pos'], task['part_size'],
                                    retry_config['max_retries'], retry_config['strategy']
                                )
                                new_parts.append(retry_result)
                                print(f"✅ Part {failed_part} retry successful!")
                                
                                # Continue with remaining parts
                                continue
                                
                            except Exception as retry_error:
                                print(f"❌ Part {failed_part} retry failed: {retry_error}")
                                return False
                        
                        elif choice == '2':
                            # Retry all remaining parts
                            print(f"\n🔄 Retrying all remaining parts...")
                            return self.start_multipart_upload(
                                bucket, key, file_path, part_size_mb, max_workers, continue_upload=True, retry_config=retry_config
                            )
                        
                        else:  # choice == '3'
                            print(f"\n💾 Upload state saved. You can continue later by choosing 'Continue Previous Upload'")
                            return False
            
            # Update completed parts
            completed_parts.extend(new_parts)
        
        # Complete multipart upload
        try:
            parts_list = [{'PartNumber': p['PartNumber'], 'ETag': p['ETag']} for p in completed_parts]
            parts_list.sort(key=lambda x: x['PartNumber'])
            
            print(f"\n🔄 Completing multipart upload...")
            
            response = self.s3_client.complete_multipart_upload(
                Bucket=bucket,
                Key=key,
                UploadId=upload_id,
                MultipartUpload={'Parts': parts_list}
            )
            
            # Calculate stats
            if upload_tasks:  # Only calculate if we uploaded new parts
                end_time = time.time()
                upload_time = end_time - start_time
                upload_speed = file_size / upload_time / (1024**2) if upload_time > 0 else 0
            else:
                upload_time = 0
                upload_speed = 0
            
            print(f"\n🎉 Upload completed successfully!")
            print(f"   - File: {key}")
            print(f"   - Size: {file_size:,} bytes ({file_size / (1024**2):.2f} MB)")
            if upload_time > 0:
                print(f"   - Time: {upload_time:.2f} seconds")
                print(f"   - Speed: {upload_speed:.2f} MB/s")
            print(f"   - ETag: {response.get('ETag', 'N/A')}")
            
            # Clean up state file
            if os.path.exists("upload_state.json"):
                os.remove("upload_state.json")
                print(f"🧹 Cleaned up upload state file")
            
            return True
            
        except ClientError as e:
            print(f"❌ Failed to complete upload: {e}")
            # Save state for retry
            self.save_upload_state(upload_id, bucket, key, completed_parts)
            return False

    def retry_specific_parts(self, bucket, key, file_path, part_numbers, part_size_mb=10):
        """Retry specific parts of an upload."""
        upload_state = self.load_upload_state()
        if not upload_state:
            print("❌ No upload state found. Cannot retry parts.")
            return False
        
        upload_id = upload_state['upload_id']
        completed_parts = upload_state['parts']
        
        file_size = os.path.getsize(file_path)
        part_size_bytes = part_size_mb * 1024 * 1024
        
        print(f"\n🔄 Retrying parts: {part_numbers}")
        
        for part_number in part_numbers:
            try:
                # Calculate part position and size
                start_pos = (part_number - 1) * part_size_bytes
                current_part_size = min(part_size_bytes, file_size - start_pos)
                
                # Remove old part if exists
                completed_parts = [p for p in completed_parts if p['PartNumber'] != part_number]
                
                # Upload part
                part_result = self.upload_part_with_retry(
                    file_path, bucket, key, upload_id, part_number, start_pos, current_part_size
                )
                
                # Add to completed parts
                completed_parts.append(part_result)
                
                print(f"✅ Part {part_number} retried successfully")
                
            except Exception as e:
                print(f"❌ Failed to retry part {part_number}: {e}")
                
        # Save updated state
        self.save_upload_state(upload_id, bucket, key, completed_parts)
        return True

    def list_failed_parts(self):
        """List parts that haven't been uploaded yet."""
        upload_state = self.load_upload_state()
        if not upload_state:
            print("❌ No upload state found.")
            return []
        
        completed_parts = upload_state.get('parts', [])
        completed_numbers = {p['PartNumber'] for p in completed_parts}
        
        # Estimate total parts (this is approximate)
        max_part = max(completed_numbers) if completed_numbers else 0
        
        print(f"\n📊 Upload Status:")
        print(f"   - Completed parts: {len(completed_numbers)}")
        print(f"   - Highest part number: {max_part}")
        
        # Show completed parts
        if completed_numbers:
            completed_list = sorted(completed_numbers)
            print(f"   - Completed: {completed_list}")
        
        return list(completed_numbers)

def get_retry_config():
    """Get retry configuration from user."""
    print(f"\n🔁 Retry Configuration:")
    
    # Retry strategy
    print(f"\nRetry strategy when parts fail:")
    print(f"1. Retry only specific failed parts (recommended)")
    print(f"2. Retry all remaining parts")
    
    while True:
        try:
            strategy_choice = int(input("Enter choice (1-2, default: 1): ").strip() or "1")
            if strategy_choice in [1, 2]:
                break
            print("Please enter 1 or 2!")
        except ValueError:
            print("Please enter a valid number!")
    
    strategy = 'specific' if strategy_choice == 1 else 'all'
    
    # Number of retries
    while True:
        try:
            max_retries = int(input("Enter max retries per part (1-10, default: 3): ").strip() or "3")
            if 1 <= max_retries <= 10:
                break
            print("Max retries must be between 1 and 10!")
        except ValueError:
            print("Please enter a valid number!")
    
    print(f"\n✅ Retry Configuration Set:")
    print(f"   - Strategy: {strategy.upper()} parts retry")
    print(f"   - Max retries per part: {max_retries}")
    
    return {
        'strategy': strategy,
        'max_retries': max_retries
    }

def get_user_input():
    """Get user input for upload parameters."""
    print("=== S3 Multipart Upload with Retry ===\n")
    
    print("Choose operation:")
    print("1. Generate test file and upload")
    print("2. Upload existing file")
    print("3. Continue previous upload")
    print("4. Retry specific parts")
    print("5. List upload status")
    
    while True:
        try:
            choice = int(input("\nEnter choice (1-5): ").strip())
            if 1 <= choice <= 5:
                break
            print("Please enter a number between 1 and 5!")
        except ValueError:
            print("Please enter a valid number!")
    
    # Debug mode
    debug_input = input("Enable debug mode? (y/n, default: n): ").strip().lower()
    debug_mode = debug_input == 'y'
    
    if choice == 5:  # List status only
        return choice, None, None, None, None, None, debug_mode, None
    
    # Get bucket name
    while True:
        bucket_name = input("Enter bucket name: ").strip()
        if bucket_name:
            break
        print("Bucket name cannot be empty!")
    
    if choice == 1:  # Generate and upload
        while True:
            try:
                file_size = int(input("Enter test file size in MB: ").strip())
                if file_size > 0:
                    break
                print("File size must be greater than 0!")
            except ValueError:
                print("Please enter a valid number!")
        
        filename = input("Enter test filename (default: test_file.bin): ").strip() or "test_file.bin"
        object_key = input(f"Enter S3 object key (default: {filename}): ").strip() or filename
        
        # Get retry configuration
        retry_config = get_retry_config()
        
        return choice, bucket_name, object_key, filename, file_size, None, debug_mode, retry_config
    
    elif choice == 2:  # Upload existing file
        while True:
            filename = input("Enter file path to upload: ").strip()
            if filename and os.path.exists(filename):
                break
            print("File not found! Please enter a valid file path.")
        
        object_key = input(f"Enter S3 object key (default: {os.path.basename(filename)}): ").strip()
        if not object_key:
            object_key = os.path.basename(filename)
        
        # Get retry configuration
        retry_config = get_retry_config()
        
        return choice, bucket_name, object_key, filename, None, None, debug_mode, retry_config
    
    elif choice == 3:  # Continue upload
        return choice, bucket_name, None, None, None, None, debug_mode, None
    
    elif choice == 4:  # Retry parts
        parts_input = input("Enter part numbers to retry (comma-separated): ").strip()
        try:
            part_numbers = [int(x.strip()) for x in parts_input.split(',')]
            return choice, bucket_name, None, None, None, part_numbers, debug_mode, None
        except ValueError:
            print("Invalid part numbers format!")
            return None, None, None, None, None, None, debug_mode, None

def main():
    """Main function."""
    # S3-compatible endpoint configuration
    ENDPOINT_URL = "s3.us-or.edgedrive.com"
    REGION = "us-or"
    ACCESS_KEY = "Z7lwx3jOvnlCE1FSr2MX"
    SECRET_KEY = "QHqP4usPfZI5Fz0p4IDIGklpZ2Oy36VLiI2Nas6c"
    
    try:
        # Get user input
        result = get_user_input()
        if result is None or result[0] is None:
            return
        
        choice, bucket_name, object_key, filename, file_size, part_numbers, debug_mode, retry_config = result
        
        # Initialize uploader
        uploader = S3MultipartUploadRetry(
            endpoint_url=ENDPOINT_URL,
            access_key=ACCESS_KEY,
            secret_key=SECRET_KEY,
            region=REGION,
            debug=debug_mode
        )
        
        if choice == 1:  # Generate and upload
            # Generate test file
            test_file = uploader.generate_test_file(filename, file_size)
            
            # Get multipart parameters
            while True:
                try:
                    part_size = int(input("Enter part size in MB (default: 10): ").strip() or "10")
                    if part_size > 0:
                        break
                    print("Part size must be greater than 0!")
                except ValueError:
                    print("Please enter a valid number!")
            
            while True:
                try:
                    max_workers = int(input("Enter max concurrent workers (default: 3): ").strip() or "3")
                    if 1 <= max_workers <= 10:
                        break
                    print("Max workers must be between 1 and 10!")
                except ValueError:
                    print("Please enter a valid number!")
            
            # Start upload
            success = uploader.start_multipart_upload(
                bucket_name, object_key, test_file, part_size, max_workers, retry_config=retry_config
            )
            
            if success:
                # Clean up test file
                cleanup = input("Delete test file? (y/n, default: y): ").strip().lower()
                if cleanup != 'n':
                    os.remove(test_file)
                    print(f"🧹 Test file '{test_file}' deleted")
        
        elif choice == 2:  # Upload existing file
            # Get multipart parameters
            while True:
                try:
                    part_size = int(input("Enter part size in MB (default: 10): ").strip() or "10")
                    if part_size > 0:
                        break
                    print("Part size must be greater than 0!")
                except ValueError:
                    print("Please enter a valid number!")
            
            while True:
                try:
                    max_workers = int(input("Enter max concurrent workers (default: 3): ").strip() or "3")
                    if 1 <= max_workers <= 10:
                        break
                    print("Max workers must be between 1 and 10!")
                except ValueError:
                    print("Please enter a valid number!")
            
            # Start upload
            uploader.start_multipart_upload(
                bucket_name, object_key, filename, part_size, max_workers, retry_config=retry_config
            )
        
        elif choice == 3:  # Continue upload
            # Load state to get file info
            state = uploader.load_upload_state()
            if state:
                print("Continuing upload...")
                # We need the original file path - this could be improved
                filename = input("Enter original file path: ").strip()
                if os.path.exists(filename):
                    uploader.start_multipart_upload(
                        state['bucket'], state['key'], filename, continue_upload=True
                    )
                else:
                    print("❌ Original file not found!")
        
        elif choice == 4:  # Retry parts
            # Load state and retry
            state = uploader.load_upload_state()
            if state and part_numbers:
                filename = input("Enter original file path: ").strip()
                if os.path.exists(filename):
                    part_size = int(input("Enter part size in MB (default: 10): ").strip() or "10")
                    uploader.retry_specific_parts(
                        state['bucket'], state['key'], filename, part_numbers, part_size
                    )
                else:
                    print("❌ Original file not found!")
        
        elif choice == 5:  # List status
            uploader.list_failed_parts()
        
    except KeyboardInterrupt:
        print("\n\n🛑 Operation cancelled by user.")
    except Exception as e:
        print(f"\n❌ Error: {e}")

if __name__ == "__main__":
    main()