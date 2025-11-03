"""
Document Classification Service Module
Handles PDF classification functionality within the merged document processor
"""
import logging
import asyncio
import aiohttp
import requests
import json
import io
from datetime import datetime
from typing import Optional, Dict, Any

# Import shared utilities and configuration
from config import config
from auth import AuthHelper
from shared_utils import (
    BlobStorageManager, CloudEventParser, APINotificationManager, 
    PathManager, FileValidator, ErrorHandler
)


class ClassificationService:
    """Handles all PDF classification operations"""
    
    def __init__(self):
        """Initialize classification service"""
        self.blob_manager = BlobStorageManager()
        self.auth_helper = AuthHelper()
    
    def compress_pdf_for_api(self, pdf_content: bytes, file_name: str) -> Optional[bytes]:
        """
        Compress PDF content for API submission when file is larger than threshold.
        Uses balanced approach with configurable DPI and JPEG quality.
        """
        try:
            # Try to import compression libraries dynamically
            import fitz  # PyMuPDF
            from PIL import Image
            
            logging.info(f"Starting PDF compression for {file_name}")
            logging.info(f"Compression settings: {config.COMPRESSION_DPI} DPI, {config.COMPRESSION_JPEG_QUALITY}% JPEG quality")
            
            original_size_mb = len(pdf_content) / (1024 * 1024)
            logging.info(f"Original size: {original_size_mb:.2f} MB")
            
            # Open PDF from bytes
            src_doc = fitz.open("pdf", pdf_content)
            
            # Create new optimized document
            new_doc = fitz.open()
            
            pages_processed = 0
            
            for page_num in range(len(src_doc)):
                logging.info(f"Processing page {page_num + 1}/{len(src_doc)} for {file_name}")
                
                src_page = src_doc[page_num]
                
                # Convert page to image at specified DPI
                mat = fitz.Matrix(config.COMPRESSION_DPI/72, config.COMPRESSION_DPI/72)  # 72 is default DPI
                pix = src_page.get_pixmap(matrix=mat)
                
                # Convert to PIL Image for JPEG optimization
                img_data = pix.tobytes("png")
                img = Image.open(io.BytesIO(img_data))
                
                # Convert to RGB for JPEG compression
                if img.mode in ('RGBA', 'LA'):
                    rgb_img = Image.new('RGB', img.size, (255, 255, 255))
                    if img.mode == 'RGBA':
                        rgb_img.paste(img, mask=img.split()[-1])
                    else:
                        rgb_img.paste(img)
                    img = rgb_img
                elif img.mode != 'RGB':
                    img = img.convert('RGB')
                
                # Save as optimized JPEG
                img_buffer = io.BytesIO()
                img.save(img_buffer, format='JPEG', 
                        quality=config.COMPRESSION_JPEG_QUALITY, 
                        optimize=True)
                
                compressed_img_data = img_buffer.getvalue()
                
                # Create new page and insert optimized image
                page_rect = src_page.rect
                new_page = new_doc.new_page(width=page_rect.width, height=page_rect.height)
                new_page.insert_image(page_rect, stream=compressed_img_data)
                
                pages_processed += 1
                
                # Cleanup
                img.close()
                img_buffer.close()
                pix = None
            
            # Copy basic metadata
            try:
                metadata = src_doc.metadata
                new_doc.set_metadata(metadata)
            except Exception as meta_error:
                logging.warning(f"Could not copy metadata for {file_name}: {str(meta_error)}")
            
            # Save compressed PDF to bytes
            compressed_pdf_bytes = new_doc.tobytes(
                garbage=4,
                clean=True, 
                deflate=True,
                deflate_images=True,
                deflate_fonts=True,
                pretty=False
            )
            
            # Calculate compression results
            compressed_size_mb = len(compressed_pdf_bytes) / (1024 * 1024)
            compression_ratio = ((len(pdf_content) - len(compressed_pdf_bytes)) / len(pdf_content)) * 100
            
            # Cleanup
            src_doc.close()
            new_doc.close()
            
            logging.info(f"Compression completed for {file_name}")
            logging.info(f"Compressed size: {compressed_size_mb:.2f} MB")
            logging.info(f"Size reduction: {compression_ratio:.1f}%")
            logging.info(f"Pages processed: {pages_processed}")
            
            return compressed_pdf_bytes
            
        except ImportError as import_error:
            logging.warning(f"PDF compression not available for {file_name} - missing dependencies: {str(import_error)}")
            logging.warning("Make sure PyMuPDF and Pillow are installed: pip install PyMuPDF>=1.23.0 Pillow>=10.0.0")
            return None
        except Exception as e:
            logging.error(f"Error compressing PDF {file_name}: {str(e)}")
            import traceback
            logging.error(f"Compression error details: {traceback.format_exc()}")
            return None
    
    async def call_classification_api(self, pdf_content: bytes, file_name: str) -> Optional[Dict[str, Any]]:
        """Call the classification API with retry logic (3 attempts)"""
        max_retries = 3
        base_delay = 1  # Start with 1 second delay
        
        for attempt in range(max_retries):
            try:
                logging.info(f"Classification API call attempt {attempt + 1}/{max_retries} for file: {file_name}")
                
                # Check file size and compress if needed
                file_size_mb = len(pdf_content) / (1024 * 1024)
                api_content = pdf_content
                
                if file_size_mb > config.MAX_FILE_SIZE_MB:
                    logging.info(f"File {file_name} size ({file_size_mb:.2f} MB) exceeds threshold ({config.MAX_FILE_SIZE_MB} MB), attempting compression")
                    compressed_content = self.compress_pdf_for_api(pdf_content, file_name)
                    
                    if compressed_content:
                        compressed_size_mb = len(compressed_content) / (1024 * 1024)
                        logging.info(f"Using compressed version for API: {compressed_size_mb:.2f} MB")
                        api_content = compressed_content
                    else:
                        logging.warning(f"Compression failed, using original file for API: {file_size_mb:.2f} MB")
                
                # Prepare the multipart form data
                data = aiohttp.FormData()
                data.add_field('file', api_content, filename=file_name, content_type='application/pdf')
                
                # Add API code if configured
                if config.CLASSIFICATION_API_CODE:
                    data.add_field('code', config.CLASSIFICATION_API_CODE)
                
                timeout = aiohttp.ClientTimeout(total=config.CLASSIFICATION_API_TIMEOUT)
                
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.post(config.CLASSIFICATION_API_URL, data=data) as response:
                        response_text = await response.text()
                        logging.info(f"Classification API response status: {response.status}")
                        
                        if response.status == 200:
                            try:
                                result = json.loads(response_text)
                                logging.info(f"Classification API successful for {file_name}")
                                logging.info(f"Classification result: {result}")
                                return result
                            except json.JSONDecodeError as e:
                                logging.error(f"Invalid JSON response from classification API: {str(e)}")
                                logging.error(f"Response text: {response_text}")
                        else:
                            logging.error(f"Classification API returned status {response.status}: {response_text}")
                
                # If we got here, the attempt failed
                if attempt < max_retries - 1:
                    delay = base_delay * (2 ** attempt)  # Exponential backoff
                    logging.info(f"Retrying classification API call in {delay} seconds...")
                    await asyncio.sleep(delay)
                
            except asyncio.TimeoutError:
                logging.error(f"Classification API timeout on attempt {attempt + 1} for {file_name}")
                if attempt < max_retries - 1:
                    delay = base_delay * (2 ** attempt)
                    logging.info(f"Retrying after timeout in {delay} seconds...")
                    await asyncio.sleep(delay)
            except Exception as e:
                logging.error(f"Classification API error on attempt {attempt + 1} for {file_name}: {str(e)}")
                if attempt < max_retries - 1:
                    delay = base_delay * (2 ** attempt)
                    logging.info(f"Retrying after error in {delay} seconds...")
                    await asyncio.sleep(delay)
        
        logging.error(f"Classification API failed after {max_retries} attempts for {file_name}")
        return None
    
    async def upload_classified_pdf(self, pdf_content: bytes, file_name: str, classification_result: dict, 
                                  file_id: str, cloud_event: dict = None) -> dict:
        """Upload classified PDF to classification container with metadata"""
        try:
            # Prepare metadata for the classified file
            classified_metadata = {
                'classified_at': datetime.utcnow().isoformat(),
                'original_filename': file_name,
                'service_type': 'classification',
                'file_id': file_id
            }
            
            # Add classification results to metadata
            if classification_result:
                classified_metadata['classification_category'] = str(classification_result.get('category', ''))
                classified_metadata['classification_confidence'] = str(classification_result.get('confidence', ''))
                classified_metadata['classification_details'] = json.dumps(classification_result)
            
            # Add cloud event information if available
            if cloud_event:
                classified_metadata['source_event_id'] = cloud_event.get('id', '')
                classified_metadata['source_event_time'] = cloud_event.get('time', '')
            
            logging.info(f'Uploading classified PDF with metadata: {classified_metadata}')
            
            # Upload using shared blob manager
            upload_result = await self.blob_manager.upload_blob(
                container_name=config.CLASSIFICATION_CONTAINER,
                blob_name=file_name,
                content=pdf_content,  # Always upload original content, not compressed
                metadata=classified_metadata,
                content_type='application/pdf'
            )
            
            if upload_result['success']:
                logging.info(f'Successfully uploaded classified PDF: {file_name}')
                
                # Construct the classified blob URL
                try:
                    account_name = config.get_storage_account_name()
                    if account_name:
                        classified_url = f"https://{account_name}.blob.core.windows.net/{config.CLASSIFICATION_CONTAINER}/{file_name}"
                        upload_result['classified_url'] = classified_url
                except Exception as url_error:
                    logging.warning(f"Could not construct classified blob URL: {str(url_error)}")
            
            return upload_result
            
        except Exception as e:
            error_msg = f'Upload classified PDF error: {str(e)}'
            logging.error(error_msg)
            return {'success': False, 'error': error_msg}
    
    async def fetch_and_update_metadata_json(self, file_id: str, classification_result: dict, 
                                           blob_metadata: dict = None, cloud_event: dict = None, 
                                           classified_pdf_url: str = "") -> dict:
        """Fetch and update metadata JSON from jsonfiles container"""
        try:
            json_filename = f"{file_id}.json"
            
            # Try to download existing metadata JSON
            try:
                json_content, json_metadata = self.blob_manager.download_blob_content_with_metadata(
                    config.METADATA_CONTAINER, json_filename
                )
                
                if json_content:
                    metadata_json = json.loads(json_content.decode('utf-8'))
                    logging.info(f"Found existing metadata JSON for file_id: {file_id}")
                else:
                    metadata_json = {}
                    logging.info(f"No existing metadata JSON found for file_id: {file_id}, creating new one")
                    
            except Exception as e:
                logging.warning(f"Could not load existing metadata JSON for file_id: {file_id}: {str(e)}")
                metadata_json = {}
            
            # Update metadata with classification results
            metadata_json.update({
                'classification_timestamp': datetime.utcnow().isoformat(),
                'classification_result': classification_result,
                'classified_pdf_url': classified_pdf_url,
                'processing_status': 'classified'
            })
            
            # Add additional metadata if available
            if blob_metadata:
                metadata_json['source_blob_metadata'] = blob_metadata
            
            if cloud_event:
                metadata_json['source_cloud_event'] = {
                    'id': cloud_event.get('id'),
                    'time': cloud_event.get('time'),
                    'type': cloud_event.get('type')
                }
            
            # Upload updated metadata JSON
            updated_json_content = json.dumps(metadata_json, indent=2).encode('utf-8')
            
            upload_result = await self.blob_manager.upload_blob(
                container_name=config.METADATA_CONTAINER,
                blob_name=json_filename,
                content=updated_json_content,
                metadata={'file_id': file_id, 'updated_at': datetime.utcnow().isoformat()},
                content_type='application/json'
            )
            
            if upload_result['success']:
                logging.info(f"Successfully updated metadata JSON for file_id: {file_id}")
            
            return upload_result
            
        except Exception as e:
            error_msg = f'Error updating metadata JSON for file_id {file_id}: {str(e)}'
            logging.error(error_msg)
            return {'success': False, 'error': error_msg}
    
    async def update_workflow_status(self, file_id: str, status_code: int, file_name: str, 
                                   classification_result: dict = None, error_details: str = None,
                                   blob_metadata: dict = None, cloud_event: dict = None,
                                   classified_pdf_url: str = "") -> dict:
        """Update WMT database with classification results"""
        try:
            if not config.TRANSACTION_URL:
                logging.warning("TRANSACTION_URL not configured, skipping WMT update")
                return {'success': False, 'error': 'TRANSACTION_URL not configured'}
            
            # Prepare payload for WMT API
            wmt_payload = {
                "id": int(file_id),
                "processCode": config.PROCESS_CODE,
                "orgId": config.ORG_ID,
                "status": status_code,
                "transactionType": config.TRANSACTION_TYPE,
                "clientId": config.CLIENT_ID,
                "fileName": file_name,
                "fileType": config.FILE_TYPE
            }
            
            # Add classification details if available and successful
            if classification_result and status_code == config.STATUS_COMPLETED:
                wmt_payload.update({
                    "classificationCategory": str(classification_result.get('category', '')),
                    "classificationConfidence": str(classification_result.get('confidence', '')),
                    "classifiedPdfUrl": classified_pdf_url
                })
            
            # Add error details if this is an exception status
            if error_details and status_code == config.STATUS_EXCEPTION:
                wmt_payload["errorDetails"] = error_details[:500]  # Limit error message length
            
            logging.info(f"Updating WMT with payload: {json.dumps(wmt_payload, indent=2)}")
            
            # Get authentication headers
            headers = self.auth_helper.get_auth_headers()
            
            # Make API call to update WMT
            response = requests.put(
                config.TRANSACTION_URL,
                json=wmt_payload,
                headers=headers,
                timeout=30
            )
            
            if response.status_code in [200, 201, 204]:
                logging.info(f"Successfully updated WMT for file_id: {file_id} with status: {status_code}")
                return {'success': True, 'status_code': response.status_code}
            else:
                error_msg = f"WMT API returned status {response.status_code}: {response.text}"
                logging.error(error_msg)
                return {'success': False, 'error': error_msg}
                
        except Exception as e:
            error_msg = f'Error updating WMT for file_id {file_id}: {str(e)}'
            logging.error(error_msg)
            return {'success': False, 'error': error_msg}
    
    async def process_pdf_classification(self, pdf_content: bytes, file_name: str, file_id: str, 
                                       blob_metadata: dict = None, cloud_event: dict = None) -> dict:
        """Process PDF through classification API and store results with retry logic and exception handling"""
        try:
            # Perform login if credentials are configured
            if config.LOGIN_URL and config.LOGIN_EMAIL and config.LOGIN_PASSWORD:
                login_success = self.auth_helper.login()
                if not login_success:
                    logging.error('Login failed - continuing without authentication')
            
            # Call classification API with retry logic (3 attempts)
            classification_result = await self.call_classification_api(pdf_content, file_name)
            
            if not classification_result:
                # All retry attempts failed - handle as exception
                logging.error(f'Classification API call failed after 3 attempts for: {file_name}')
                
                # Get source file URL for SharePoint upload
                source_file_url = ""
                if cloud_event and cloud_event.get('data'):
                    source_file_url = cloud_event['data'].get('url', '') or cloud_event['data'].get('blobUrl', '')
                
                # Upload to SharePoint exception folder
                sharepoint_result = {'success': False}
                if source_file_url:
                    sharepoint_result = APINotificationManager.move_file_to_sharepoint(
                        source_file_url, file_name, "Classification"
                    )
                
                # Update WMT with status code 4 (exception)
                workflow_update_result = {'success': False}
                if file_id and config.TRANSACTION_URL:
                    error_details = f"Classification API failed after 3 retry attempts"
                    workflow_update_result = await self.update_workflow_status(
                        file_id=file_id,
                        status_code=config.STATUS_EXCEPTION,
                        file_name=file_name,
                        classification_result=None,
                        error_details=error_details,
                        blob_metadata=blob_metadata,
                        cloud_event=cloud_event,
                        classified_pdf_url=""
                    )
                
                return {
                    'success': False,
                    'error': 'Classification API failed after retry attempts',
                    'file_id': file_id,
                    'sharepoint_result': sharepoint_result,
                    'workflow_result': workflow_update_result,
                    'retry_attempts': 3,
                    'status_code': config.STATUS_EXCEPTION
                }
            
            logging.info(f"Classification successful for {file_name}: {classification_result}")
            
            # Log file size information for monitoring
            file_size_mb = len(pdf_content) / (1024 * 1024)
            logging.info(f'Processing completed for {file_name} - Original size: {file_size_mb:.2f} MB')
            
            # Upload classified PDF with file_id (always uploads original content)
            upload_result = await self.upload_classified_pdf(
                pdf_content, file_name, classification_result, file_id, cloud_event
            )
            if not upload_result['success']:
                logging.error(f'Upload failed for: {file_name}')
                return upload_result
            
            # Fetch and update metadata JSON from jsonfiles container
            updated_metadata_result = await self.fetch_and_update_metadata_json(
                file_id,
                classification_result,
                blob_metadata,
                cloud_event,
                upload_result.get('classified_url', '')
            )
            if not updated_metadata_result['success']:
                logging.warning(f'Metadata JSON update failed for file_id: {file_id} - {updated_metadata_result.get("error")}')
            
            # Update database with classification results via API if file_id exists
            workflow_update_result = {'success': False}
            if file_id and config.TRANSACTION_URL:
                classified_pdf_url = upload_result.get('classified_url', '')
                workflow_update_result = await self.update_workflow_status(
                    file_id=file_id,
                    status_code=config.STATUS_COMPLETED,
                    file_name=file_name,
                    classification_result=classification_result,
                    blob_metadata=blob_metadata,
                    cloud_event=cloud_event,
                    classified_pdf_url=classified_pdf_url
                )
            
            return {
                'success': True,
                'file_id': file_id,
                'classification_result': classification_result,
                'upload_result': upload_result,
                'metadata_result': updated_metadata_result,
                'workflow_result': workflow_update_result
            }
            
        except Exception as e:
            return await self.handle_processing_exception(
                e, file_name, file_id, blob_metadata, cloud_event
            )
    
    async def handle_processing_exception(self, error: Exception, file_name: str, file_id: str, 
                                        blob_metadata: dict = None, cloud_event: dict = None) -> dict:
        """Handle processing exceptions"""
        logging.error(f'Error processing message: {str(error)}')
        
        try:
            # Get source file URL for SharePoint upload
            source_file_url = ""
            if cloud_event and cloud_event.get('data'):
                source_file_url = cloud_event['data'].get('url', '') or cloud_event['data'].get('blobUrl', '')
            
            # Upload to SharePoint exception folder
            sharepoint_result = {'success': False}
            if source_file_url:
                sharepoint_result = APINotificationManager.move_file_to_sharepoint(
                    source_file_url, file_name, "Classification"
                )
            
            # Update WMT with status code 4 (exception)
            workflow_update_result = {'success': False}
            if file_id and config.TRANSACTION_URL:
                error_details = f"Processing exception: {str(error)}"
                workflow_update_result = await self.update_workflow_status(
                    file_id=file_id,
                    status_code=config.STATUS_EXCEPTION,
                    file_name=file_name,
                    classification_result=None,
                    error_details=error_details,
                    blob_metadata=blob_metadata,
                    cloud_event=cloud_event,
                    classified_pdf_url=""
                )
                
        except Exception as exception_error:
            logging.error(f'Error handling processing exception for {file_name}: {str(exception_error)}')
        
        return {
            'success': False,
            'error': str(error),
            'file_id': file_id,
            'status_code': config.STATUS_EXCEPTION
        }
    
    async def process_queue_message(self, message_text: str, message_id: str) -> dict:
        """Process a queue message for classification service"""
        try:
            logging.info(f'Processing classification queue message: {message_id}')
            logging.info(f'Queue message received: {message_text}')
            
            # Parse CloudEvent message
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
            
            # Validate container - classification service processes from stamped container
            if not FileValidator.validate_container_for_service(container_name, config.INPUT_CONTAINER, "classification"):
                return {'success': True, 'skipped': True, 'reason': f'Not in input container ({config.INPUT_CONTAINER})'}
            
            # Extract file_id from blob metadata for processing
            pdf_content, blob_metadata = self.blob_manager.download_blob_content_with_metadata(container_name, blob_name)
            
            if not pdf_content:
                logging.error(f'Failed to download blob: {blob_name}')
                return {'success': False, 'error': f'Failed to download blob: {blob_name}'}
            
            # Get file_id from metadata or cloud event
            file_id = ""
            if blob_metadata:
                file_id = blob_metadata.get('file_id', '')
            
            if not file_id:
                file_id = event_data.get('id', '')
            
            logging.info(f'Processing classification for file_id: {file_id}, file: {file_name}')
            
            # Process PDF classification with timeout
            result = await asyncio.wait_for(
                self.process_pdf_classification(pdf_content, file_name, file_id, blob_metadata, event_data),
                timeout=config.MAX_TIMEOUT
            )
            
            if result['success']:
                logging.info(f'Successfully processed: {file_name}')
                
                # Delete source file from input container after successful processing
                try:
                    delete_success = await self.blob_manager.delete_blob(container_name, blob_name)
                    if delete_success:
                        logging.info(f'Successfully deleted source file from input container: {file_name}')
                    else:
                        logging.warning(f'Failed to delete source file: {file_name}')
                except Exception as delete_error:
                    logging.error(f'Error deleting source file {file_name}: {str(delete_error)}')
            else:
                # Processing failed - error already logged and handled
                error_msg = result.get('error', 'Unknown error')
                status_code = result.get('status_code', 'unknown')
                logging.error(f'Processing failed for {file_name}: {error_msg} (status: {status_code})')
                logging.info(f'Source file retained in input container due to processing failure: {file_name}')
            
            return result
            
        except asyncio.TimeoutError:
            return await ErrorHandler.handle_timeout_error(
                file_name if 'file_name' in locals() else 'unknown_file',
                config.MAX_TIMEOUT,
                file_id if 'file_id' in locals() else '',
                blob_url if 'blob_url' in locals() else '',
                container_name if 'container_name' in locals() else '',
                "Classification"
            )
        except Exception as e:
            return await ErrorHandler.handle_processing_error(
                e,
                file_name if 'file_name' in locals() else 'unknown_file',
                file_id if 'file_id' in locals() else '',
                blob_url if 'blob_url' in locals() else '',
                container_name if 'container_name' in locals() else '',
                "Classification"
            )


# Create service instance for use by function app
classification_service = ClassificationService()