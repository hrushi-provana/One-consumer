"""
Watermark/Stamping Service Module
Handles PDF stamping functionality within the merged document processor
"""
import logging
import asyncio
import aiohttp
from datetime import datetime
from typing import Optional, Dict, Any
from urllib.parse import urlparse

# Import shared utilities and configuration
from config import config
from shared_utils import (
    BlobStorageManager, CloudEventParser, APINotificationManager, 
    PathManager, FileValidator, ErrorHandler
)


class StampingService:
    """Handles all PDF stamping operations"""
    
    def __init__(self):
        """Initialize stamping service"""
        self.blob_manager = BlobStorageManager()
    
    async def call_stamping_api(self, pdf_content: bytes, file_name: str) -> Optional[bytes]:
        """Call the stamping API to process PDF"""
        try:
            logging.info(f"Calling stamping API for file: {file_name}")
            logging.info(f"API URL: {config.STAMPING_API_URL}")
            
            # Prepare form data for stamping
            data = aiohttp.FormData()
            data.add_field('file', pdf_content, filename=file_name, content_type='application/pdf')
            data.add_field('shape', config.STAMP_SHAPE)
            data.add_field('line1', config.STAMP_LINE1)
            data.add_field('line2', config.STAMP_LINE2)
            
            timeout = aiohttp.ClientTimeout(total=config.STAMPING_API_TIMEOUT)
            
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(config.STAMPING_API_URL, data=data) as response:
                    logging.info(f"Stamping API response status: {response.status}")
                    if response.status == 200:
                        content = await response.read()
                        logging.info(f"Successfully received stamped PDF: {len(content)} bytes")
                        return content
                    else:
                        error_text = await response.text()
                        error_msg = f'Stamping API error {response.status}: {error_text}'
                        logging.error(error_msg)
                        return None
                        
        except aiohttp.ClientConnectorError as e:
            error_msg = f'Connection error to stamping API: {str(e)} - API endpoint not reachable: {config.STAMPING_API_URL}'
            logging.error(error_msg)
            return None
        except asyncio.TimeoutError:
            error_msg = f'Timeout calling stamping API after {config.STAMPING_API_TIMEOUT} seconds'
            logging.error(error_msg)
            return None
        except Exception as e:
            error_msg = f'Stamping API call error: {str(e)}'
            logging.error(error_msg)
            return None
    
    async def upload_stamped_pdf(self, stamped_content: bytes, original_file_name: str, 
                               source_metadata: dict = None, source_blob_url: str = None) -> dict:
        """Upload stamped PDF to output container with metadata from source file"""
        try:
            # Prepare metadata for the stamped file
            stamped_metadata = {
                'stamped_at': datetime.utcnow().isoformat(),
                'original_filename': original_file_name,
                'service_type': 'stamping'
            }
            
            # Add source file URL if provided
            if source_blob_url:
                stamped_metadata['source_file_url'] = source_blob_url
                logging.info(f'Adding source_file_url to stamped file metadata: {source_blob_url}')
            
            # Add file_id from source metadata if available
            if source_metadata:
                logging.info(f'Source metadata received: {source_metadata}')
                if 'file_id' in source_metadata:
                    file_id = source_metadata['file_id']
                    stamped_metadata['file_id'] = file_id
                    logging.info(f'Adding file_id to stamped file metadata: {file_id}')
                else:
                    logging.warning(f'file_id key not found in source metadata. Available keys: {list(source_metadata.keys())}')
            else:
                logging.warning(f'No source metadata provided for file: {original_file_name}')
            
            logging.info(f'Final metadata for stamped file: {stamped_metadata}')
            
            # Upload using shared blob manager
            upload_result = await self.blob_manager.upload_blob(
                container_name=config.STAMPED_CONTAINER,
                blob_name=original_file_name,
                content=stamped_content,
                metadata=stamped_metadata,
                content_type='application/pdf'
            )
            
            if upload_result['success']:
                logging.info(f'Successfully uploaded stamped PDF: {original_file_name}')
                upload_result['stamped_filename'] = original_file_name
                
                # Construct the stamped blob URL
                try:
                    if source_blob_url:
                        parsed_url = urlparse(source_blob_url)
                        base_url = f"{parsed_url.scheme}://{parsed_url.netloc}"
                        stamped_blob_url = f"{base_url}/{config.STAMPED_CONTAINER}/{original_file_name}"
                        upload_result['stamped_blob_url'] = stamped_blob_url
                except Exception as url_error:
                    logging.warning(f"Could not construct stamped blob URL: {str(url_error)}")
                
            return upload_result
            
        except Exception as e:
            error_msg = f'Upload stamped PDF error: {str(e)}'
            logging.error(error_msg)
            return {'success': False, 'error': error_msg}
    
    async def process_pdf_stamping(self, blob_content: bytes, file_name: str, 
                                 source_metadata: dict = None, source_blob_url: str = None, 
                                 container_name: str = None) -> dict:
        """Process PDF through stamping API and upload result"""
        try:
            # Call stamping API
            stamped_content = await self.call_stamping_api(blob_content, file_name)
            if not stamped_content:
                return {'success': False, 'error': 'Stamping API call failed'}
            
            # Upload stamped PDF with source metadata and source URL
            upload_result = await self.upload_stamped_pdf(stamped_content, file_name, source_metadata, source_blob_url)
            
            return upload_result
            
        except Exception as e:
            return await ErrorHandler.handle_processing_error(
                e, file_name, source_metadata.get('file_id', '') if source_metadata else '',
                source_blob_url, container_name, "Stamping"
            )
    
    async def process_queue_message(self, message_text: str, message_id: str) -> dict:
        """Process a queue message for stamping service"""
        try:
            logging.info(f'Processing stamping queue message: {message_id}')
            logging.info(f'Queue message received: {message_text}')
            
            # Parse the CloudEvents message
            event_data = CloudEventParser.parse_cloudevent_message(message_text)
            if not event_data:
                return {'success': False, 'error': 'Failed to parse CloudEvent message'}
            
            # Check if this is a blob created event
            if not CloudEventParser.is_blob_created_event(event_data):
                event_type = event_data.get('type', '')
                logging.info(f'Skipping non-blob-created event - Type: {event_type}')
                return {'success': True, 'skipped': True, 'reason': 'Not a blob created event'}
            
            # Extract blob information from CloudEvent
            blob_url, container_name, blob_name, file_name = CloudEventParser.extract_blob_info_from_cloudevent(event_data)
            
            if not blob_name:
                logging.error('Could not extract blob name from event')
                return {'success': False, 'error': 'Could not extract blob information'}
            
            logging.info(f'Extracted - Container: {container_name}, Blob: {blob_name}, File: {file_name}')
            
            # Validate file type
            if not FileValidator.is_pdf_file(file_name):
                logging.info(f'Skipping non-PDF file: {file_name}')
                return {'success': True, 'skipped': True, 'reason': 'Not a PDF file'}
            
            # Validate container
            if not FileValidator.validate_container_for_service(container_name, config.SOURCE_CONTAINER, "stamping"):
                return {'success': True, 'skipped': True, 'reason': f'Not in source container ({config.SOURCE_CONTAINER})'}
            
            logging.info(f'Processing PDF: {file_name} from container: {container_name}')
            
            # Download and process the PDF
            download_result = self.blob_manager.download_blob_content_from_url(blob_url, container_name, blob_name)
            if not download_result:
                error_msg = f'Failed to download PDF content for: {file_name}'
                logging.error(error_msg)
                await APINotificationManager.send_exception_to_api(
                    blob_url, file_name, error_msg, container_name, "Error", "Stamp"
                )
                return {'success': False, 'error': error_msg}
            
            pdf_content, source_metadata = download_result
            
            logging.info(f'Downloaded blob - Size: {len(pdf_content)} bytes')
            if source_metadata and 'file_id' in source_metadata:
                logging.info(f'Found file_id in metadata: {source_metadata["file_id"]}')
            
            # Process PDF stamping
            result = await asyncio.wait_for(
                self.process_pdf_stamping(pdf_content, file_name, source_metadata, blob_url, container_name),
                timeout=600.0  # 10 minute timeout
            )
            
            if result['success']:
                logging.info(f'Successfully processed: {file_name}')
                # Note: We're not deleting source files or sending success notifications 
                # as per the original code comments
            else:
                error_msg = f'Failed to process: {file_name} - {result.get("error")}'
                logging.error(error_msg)
                await APINotificationManager.send_exception_to_api(
                    blob_url, file_name, error_msg, container_name, "Error", "Stamp"
                )
            
            return result
            
        except asyncio.TimeoutError:
            return await ErrorHandler.handle_timeout_error(
                file_name, 600, source_metadata.get('file_id', '') if 'source_metadata' in locals() else '',
                blob_url if 'blob_url' in locals() else '', container_name if 'container_name' in locals() else '',
                "Stamping"
            )
        except Exception as e:
            return await ErrorHandler.handle_processing_error(
                e, file_name if 'file_name' in locals() else 'unknown_file', 
                '', blob_url if 'blob_url' in locals() else '', 
                container_name if 'container_name' in locals() else '', "Stamping"
            )


# Create service instance for use by function app
stamping_service = StampingService()