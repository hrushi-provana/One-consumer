"""
Shared utilities for the merged document processing Azure Function
Contains common functions used by both stamping and classification services
"""
import logging
import json
import aiohttp
import asyncio
import os
from datetime import datetime
from typing import Optional, Tuple, Dict, Any
from azure.storage.blob import BlobServiceClient, ContentSettings
from azure.identity import DefaultAzureCredential
from urllib.parse import urlparse

# Import configuration
from config import config


class BlobStorageManager:
    """Handles all blob storage operations for both services"""
    
    @staticmethod
    def get_blob_service_client() -> BlobServiceClient:
        """Get Azure Blob Service Client with enhanced error handling"""
        try:
            # Method 1: Extract components and build explicitly (most reliable)
            account_name = config.get_storage_account_name()
            account_key = config.get_storage_account_key()
            
            if account_name and account_key:
                # Explicitly construct account URL to avoid parsing issues
                account_url = f"https://{account_name}.blob.core.windows.net"
                logging.info(f"Creating BlobServiceClient with explicit URL: {account_url}")
                
                # Create with custom timeout configuration to handle network issues
                blob_client = BlobServiceClient(
                    account_url=account_url, 
                    credential=account_key,
                )
                return blob_client
            
            # Method 2: Try multiple connection string environment variables
            storage_connection_string = config.get_storage_connection_string()
            
            if storage_connection_string and not storage_connection_string.endswith('__accountName'):
                # Fix potential Azure environment URL corruption
                if '=core.windows.net' in storage_connection_string:
                    logging.warning("Detected URL corruption in connection string, attempting fix...")
                    storage_connection_string = storage_connection_string.replace('=core.windows.net', '.blob.core.windows.net')
                
                return BlobServiceClient.from_connection_string(storage_connection_string)
            
            # Method 3: Try with account name and managed identity
            if account_name:
                credential = DefaultAzureCredential()
                account_url = f"https://{account_name}.blob.core.windows.net"
                return BlobServiceClient(account_url=account_url, credential=credential)
            
            # Fallback to default connection string from environment
            fallback_connection = config.AZURE_STORAGE_CONNECTION_STRING
            if fallback_connection:
                if '=core.windows.net' in fallback_connection:
                    fallback_connection = fallback_connection.replace('=core.windows.net', '.blob.core.windows.net')
                return BlobServiceClient.from_connection_string(fallback_connection)
            
            raise ValueError("No valid storage connection string found in environment variables")
            
        except Exception as e:
            logging.error(f"Error creating BlobServiceClient: {str(e)}")
            logging.error(f"Connection string available: {bool(config.AZURE_STORAGE_CONNECTION_STRING)}")
            logging.error(f"Account name: {config.get_storage_account_name()}")
            logging.error(f"Account key available: {bool(config.get_storage_account_key())}")
            raise e
    
    @staticmethod
    def download_blob_content_from_url(blob_url: str, container_name: str, blob_name: str) -> Optional[Tuple[bytes, dict]]:
        """Download blob content and metadata using the direct blob URL from the event"""
        try:
            # Extract storage account name from the blob URL
            parsed_url = urlparse(blob_url)
            account_name = parsed_url.hostname.split('.')[0]
            
            logging.info(f'Downloading from storage account: {account_name}')
            
            # Try with the configured connection string first
            try:
                blob_service_client = BlobStorageManager.get_blob_service_client()
                blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
                
                logging.info(f'Checking if blob exists: {blob_name}')
                if blob_client.exists():
                    blob_data = blob_client.download_blob()
                    content = blob_data.readall()
                    
                    # Get blob properties to access metadata
                    blob_properties = blob_client.get_blob_properties()
                    metadata = blob_properties.metadata or {}
                    
                    logging.info(f'Successfully downloaded blob: {blob_name} ({len(content)} bytes)')
                    logging.info(f'Raw blob metadata: {metadata}')
                    
                    return content, metadata
                else:
                    logging.error(f'Blob does not exist: {blob_name}')
            except Exception as e:
                logging.error(f'Failed with configured connection: {str(e)}')
            
            # Try to create a connection string using the extracted account name
            try:
                account_key = config.get_storage_account_key()
                
                if account_key:
                    connection_string = f"DefaultEndpointsProtocol=https;AccountName={account_name};AccountKey={account_key};EndpointSuffix=core.windows.net"
                    logging.info(f'Trying with custom connection string for account: {account_name}')
                    
                    specific_blob_service_client = BlobServiceClient.from_connection_string(connection_string)
                    specific_blob_client = specific_blob_service_client.get_blob_client(container=container_name, blob=blob_name)
                    
                    if specific_blob_client.exists():
                        blob_data = specific_blob_client.download_blob()
                        content = blob_data.readall()
                        
                        # Get blob properties to access metadata
                        blob_properties = specific_blob_client.get_blob_properties()
                        metadata = blob_properties.metadata or {}
                        
                        logging.info(f'Successfully downloaded blob using account key: {blob_name} ({len(content)} bytes)')
                        
                        return content, metadata
                    else:
                        logging.error(f'Blob does not exist in {account_name}: {blob_name}')
                        
            except Exception as e:
                logging.error(f'Failed to access with account key: {str(e)}')
            
            logging.error(f'All download methods failed for blob: {blob_name}')
            return None
            
        except Exception as e:
            logging.error(f'Error downloading blob from URL: {str(e)}')
            return None
    
    @staticmethod
    def download_blob_content_with_metadata(container_name: str, blob_name: str) -> Tuple[Optional[bytes], Optional[Dict[str, str]]]:
        """Download blob content and metadata from storage"""
        try:
            blob_service_client = BlobStorageManager.get_blob_service_client()
            blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
            
            if not blob_client.exists():
                logging.error(f'Blob does not exist: {blob_name}')
                return None, None
            
            blob_properties = blob_client.get_blob_properties()
            blob_metadata = blob_properties.metadata if blob_properties.metadata else {}
            
            blob_data = blob_client.download_blob()
            content = blob_data.readall()
            
            return content, blob_metadata
            
        except Exception as e:
            logging.error(f'Error downloading blob {blob_name}: {str(e)}')
            return None, None
    
    @staticmethod
    async def upload_blob(container_name: str, blob_name: str, content: bytes, metadata: dict = None, content_type: str = 'application/pdf') -> dict:
        """Upload blob to specified container with metadata"""
        try:
            blob_service_client = BlobStorageManager.get_blob_service_client()
            blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
            
            # Prepare metadata
            upload_metadata = metadata or {}
            upload_metadata['uploaded_at'] = datetime.utcnow().isoformat()
            
            blob_client.upload_blob(
                data=content,
                content_settings=ContentSettings(content_type=content_type),
                metadata=upload_metadata,
                overwrite=True
            )
            
            logging.info(f'Successfully uploaded blob: {blob_name} to container: {container_name}')
            return {'success': True, 'blob_name': blob_name}
        except Exception as e:
            error_msg = f'Upload blob error: {str(e)}'
            logging.error(error_msg)
            return {'success': False, 'error': error_msg}
    
    @staticmethod
    async def delete_blob(container_name: str, blob_name: str) -> bool:
        """Safely delete a blob from storage"""
        try:
            blob_service_client = BlobStorageManager.get_blob_service_client()
            blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
            
            # Check if blob exists before attempting deletion
            if blob_client.exists():
                blob_client.delete_blob()
                logging.info(f'Successfully deleted blob: {blob_name} from container: {container_name}')
                return True
            else:
                logging.warning(f'Blob not found for deletion: {blob_name} in container: {container_name}')
                return True  # Consider as success since the goal is achieved (file is not there)
                
        except Exception as e:
            error_msg = f'Error deleting blob {blob_name}: {str(e)}'
            logging.error(error_msg)
            return False


class CloudEventParser:
    """Handles parsing CloudEvent messages from queues"""
    
    @staticmethod
    def parse_cloudevent_message(message_text: str) -> Optional[dict]:
        """Parse CloudEvents v1.0 schema messages"""
        try:
            event_data = json.loads(message_text)
            
            # Validate CloudEvent structure
            if not event_data.get('type') or not event_data.get('data'):
                logging.error('Invalid CloudEvent: Missing type or data')
                return None
            
            return event_data
        except json.JSONDecodeError as e:
            logging.error(f'Failed to parse queue message as JSON: {str(e)}')
            return None
    
    @staticmethod
    def extract_blob_info_from_cloudevent(event_data: dict) -> Tuple[str, str, str, str]:
        """Extract blob information from CloudEvent data
        
        Returns:
            Tuple of (blob_url, container_name, blob_name, file_name)
        """
        blob_url = ""
        container_name = ""
        blob_name = ""
        
        # Extract blob information from CloudEvents v1.0 schema
        if event_data.get('data') and isinstance(event_data['data'], dict):
            blob_url = event_data['data'].get('url') or event_data['data'].get('blobUrl', '')
        
        # Parse blob URL to extract container and blob name
        if blob_url:
            try:
                url_parts = blob_url.split('/')
                if len(url_parts) >= 5:
                    container_name = url_parts[3]
                    blob_name = '/'.join(url_parts[4:])
            except Exception as parse_error:
                logging.error(f'Error parsing blob URL: {parse_error}')
        
        # Alternative: Extract from subject if URL parsing fails
        if not blob_name and event_data.get('subject'):
            subject_parts = event_data['subject'].split('/')
            if 'containers' in subject_parts and 'blobs' in subject_parts:
                container_idx = subject_parts.index('containers') + 1
                blob_idx = subject_parts.index('blobs') + 1
                if container_idx < len(subject_parts):
                    container_name = subject_parts[container_idx]
                if blob_idx < len(subject_parts):
                    blob_name = '/'.join(subject_parts[blob_idx:])
        
        file_name = blob_name.split('/')[-1] if '/' in blob_name and blob_name else blob_name
        
        return blob_url, container_name, blob_name, file_name
    
    @staticmethod
    def is_blob_created_event(event_data: dict) -> bool:
        """Check if the CloudEvent is a blob created event"""
        event_type = event_data.get('type', '')
        
        return (
            event_type == 'Microsoft.Storage.BlobCreated' or
            event_type == 'microsoft.storage.blobcreated' or
            (event_type and 'blobcreated' in event_type.lower()) or
            (event_data.get('data', {}).get('api') == 'PutBlob')
        )


class PathManager:
    """Handles dynamic path generation for different document states"""
    
    @staticmethod
    def create_dynamic_destination_path(file_name: str, is_completed: bool = True, service_type: str = "Stamp") -> str:
        """Create dynamic destination path for completed or exception files"""
        current_date = datetime.now()
        year = current_date.strftime('%Y')
        month = current_date.strftime('%m').lstrip('0') or '1'
        day = current_date.strftime('%d').lstrip('0') or '1'
        date_folder = f"{month}-{day}-{year}"
        
        if is_completed:
            destination_path = f"Gurstel Automation/{year}/Completed/{service_type}/{date_folder}/{file_name}"
        else:
            destination_path = f"Gurstel Automation/{year}/Exception/{service_type}/{date_folder}/{file_name}"
        
        return destination_path


class APINotificationManager:
    """Handles API notifications for both services"""
    
    @staticmethod
    async def send_exception_to_api(source_blob_url: str, file_name: str, error_message: str, 
                                  container_name: str = None, stage: str = "Error", 
                                  service_type: str = "Stamp") -> bool:
        """Send exception details to the exception handling API"""
        if not config.EXCEPTION_API_URL:
            logging.warning("EXCEPTION_API_URL not configured, skipping exception API call")
            return False
            
        try:
            # Extract container_name from source_blob_url if not provided
            if not container_name and source_blob_url:
                try:
                    parsed_url = urlparse(source_blob_url)
                    url_parts = parsed_url.path.strip('/').split('/')
                    if len(url_parts) >= 1:
                        container_name = url_parts[0]
                except:
                    container_name = "unknown_container"
            
            # Create dynamic destination path for exception files
            destination_path = PathManager.create_dynamic_destination_path(file_name, is_completed=False, service_type=service_type)
            
            # Prepare the payload with stage field as requested
            payload = {
                "source": source_blob_url,
                "destination": destination_path,
                "stage": stage
            }
            
            logging.info(f"Sending {stage.lower()} notification to API for file: {file_name}")
            logging.info(f"API payload: {json.dumps(payload, indent=2)}")
            
            timeout = aiohttp.ClientTimeout(total=config.EXCEPTION_API_TIMEOUT)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(
                    config.EXCEPTION_API_URL,
                    json=payload,
                    headers={'Content-Type': 'application/json'}
                ) as response:
                    response_text = await response.text()
                    logging.info(f"API response status: {response.status}")
                    
                    if response.status in [200, 201, 202]:
                        logging.info(f"Successfully sent {stage.lower()} notification to API for file: {file_name}")
                        return True
                    else:
                        logging.error(f"API returned status {response.status}: {response_text}")
                        return False
                        
        except Exception as e:
            logging.error(f"Error sending {stage.lower()} notification to API: {str(e)}")
            return False
    
    @staticmethod
    async def send_success_to_api(source_blob_url: str, processed_blob_url: str, file_name: str, 
                                container_name: str = None, service_type: str = "Stamp") -> bool:
        """Send success notification to the API after successful processing"""
        if not config.EXCEPTION_API_URL:
            logging.warning("EXCEPTION_API_URL not configured, skipping success API call")
            return False
            
        try:
            # Create dynamic destination path for completed files
            destination_path = PathManager.create_dynamic_destination_path(file_name, is_completed=True, service_type=service_type)
            
            # Use the processed blob URL as source for success notifications
            success_payload = {
                "source": processed_blob_url or source_blob_url,
                "destination": destination_path,
                "stage": "success"
            }
            
            logging.info(f"Sending success notification to API for file: {file_name}")
            logging.info(f"Success payload: {json.dumps(success_payload, indent=2)}")
            
            timeout = aiohttp.ClientTimeout(total=config.EXCEPTION_API_TIMEOUT)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(
                    config.EXCEPTION_API_URL,
                    json=success_payload,
                    headers={'Content-Type': 'application/json'}
                ) as response:
                    response_text = await response.text()
                    logging.info(f"Success API response status: {response.status}")
                    
                    if response.status in [200, 201, 202]:
                        logging.info(f"Successfully sent success notification to API for file: {file_name}")
                        return True
                    else:
                        logging.error(f"Success API returned status {response.status}: {response_text}")
                        return False
                        
        except Exception as e:
            logging.error(f"Error sending success notification to API: {str(e)}")
            return False
    
    @staticmethod
    def move_file_to_sharepoint(file_url: str, blob_name: str, service_type: str = "Classification") -> dict:
        """Move file to SharePoint exception folder using the file share API"""
        try:
            import requests
            
            date = datetime.today().strftime("%m-%d-%Y")
            year = datetime.today().year
            file_share_endpoint = config.FILE_SHARE_ENDPOINT
            
            if not file_share_endpoint:
                logging.error("FILE_SHARE_ENDPOINT not configured")
                return {'success': False, 'error': 'FILE_SHARE_ENDPOINT not configured'}
            
            payload = {
                "source": file_url,
                "destination": f"Gurstel Automation/{year}/Exception/{service_type}/{date}/{blob_name}",
                "stage": "success"
            }
            
            headers = {"Content-Type": "application/json"}
            
            logging.info(f"Uploading file to SharePoint: {blob_name}")
            logging.info(f"SharePoint destination: {payload['destination']}")
            
            response = requests.post(file_share_endpoint, json=payload, headers=headers, timeout=60)
            
            if response.status_code != 200:
                error_msg = f"Failed to move file to SharePoint. Status code: {response.status_code}, Response: {response.text}"
                logging.error(error_msg)
                return {'success': False, 'error': error_msg}
            else:
                logging.info(f"File moved successfully to SharePoint: {blob_name}")
                return {
                    'success': True,
                    'destination': payload['destination'],
                    'response_status': response.status_code
                }
                
        except Exception as e:
            logging.error(f"Error moving file to SharePoint: {str(e)}")
            return {'success': False, 'error': str(e)}


class FileValidator:
    """Validates file types and containers"""
    
    @staticmethod
    def is_pdf_file(file_name: str) -> bool:
        """Check if the file is a PDF"""
        return file_name.lower().endswith('.pdf')
    
    @staticmethod
    def validate_container_for_service(container_name: str, expected_container: str, service_name: str) -> bool:
        """Validate if the file is in the correct container for the service"""
        if container_name != expected_container:
            logging.info(f'Skipping file not in {expected_container} container for {service_name} service. Found in: {container_name}')
            return False
        return True


class ErrorHandler:
    """Centralized error handling for both services"""
    
    @staticmethod
    async def handle_processing_error(error: Exception, file_name: str, file_id: str = "", 
                                    blob_url: str = "", container_name: str = "", 
                                    service_type: str = "Processing") -> dict:
        """Handle processing errors with consistent logging and notification"""
        error_msg = f'{service_type} error for {file_name}: {str(error)}'
        logging.error(error_msg)
        
        # Send exception notification
        if blob_url:
            await APINotificationManager.send_exception_to_api(
                blob_url, file_name, error_msg, container_name, "Error", service_type
            )
        
        return {
            'success': False,
            'error': error_msg,
            'file_id': file_id,
            'service_type': service_type
        }
    
    @staticmethod
    async def handle_timeout_error(file_name: str, timeout_seconds: int, file_id: str = "", 
                                 blob_url: str = "", container_name: str = "", 
                                 service_type: str = "Processing") -> dict:
        """Handle timeout errors with consistent logging and notification"""
        error_msg = f'{service_type} timeout for: {file_name} - Operation exceeded {timeout_seconds} seconds'
        logging.error(error_msg)
        
        # Send exception notification
        if blob_url:
            await APINotificationManager.send_exception_to_api(
                blob_url, file_name, error_msg, container_name, "Error", service_type
            )
        
        return {
            'success': False,
            'error': error_msg,
            'file_id': file_id,
            'service_type': service_type,
            'timeout': True
        }