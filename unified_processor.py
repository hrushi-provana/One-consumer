"""
Unified Document Processing Service
Coordinates both stamping and classification services in parallel from a single queue trigger.
Results are combined and stored in the final classification container with WMT update.
"""
import logging
import asyncio
import json
from datetime import datetime
from typing import Optional, Dict, Any, Tuple

# Import individual services and utilities
from config import config
from stamping_service import StampingService
from classification_service import ClassificationService
from auth import AuthHelper
from shared_utils import (
    BlobStorageManager, CloudEventParser, APINotificationManager, 
    PathManager, FileValidator, ErrorHandler
)


class UnifiedDocumentProcessor:
    """
    Unified processor that handles both stamping and classification in parallel
    """
    
    def __init__(self):
        """Initialize unified processor with both services"""
        self.stamping_service = StampingService()
        self.classification_service = ClassificationService()
        self.blob_manager = BlobStorageManager()
        self.auth_helper = AuthHelper()
        
    async def process_pdf_parallel(self, pdf_content: bytes, file_name: str, 
                                 source_metadata: dict = None, source_blob_url: str = None,
                                 container_name: str = None, cloud_event: dict = None) -> dict:
        """
        Process PDF through both stamping and classification services in parallel
        
        Args:
            pdf_content: Original PDF content
            file_name: Name of the PDF file
            source_metadata: Metadata from source blob
            source_blob_url: URL of the source blob
            container_name: Source container name
            cloud_event: Original CloudEvent data
            
        Returns:
            Combined processing result
        """
        try:
            file_id = ""
            if source_metadata:
                file_id = source_metadata.get('file_id', '')
            if not file_id and cloud_event:
                file_id = cloud_event.get('id', '')
            
            logging.info(f"=== PARALLEL PROCESSING STARTED ===")
            logging.info(f"File: {file_name}, File ID: {file_id}")
            logging.info(f"Original PDF size: {len(pdf_content) / (1024 * 1024):.2f} MB")
            
            # Initialize authentication for WMT API (if configured)
            if config.LOGIN_URL and config.LOGIN_EMAIL and config.LOGIN_PASSWORD:
                login_success = self.auth_helper.login()
                if not login_success:
                    logging.error('WMT login failed - continuing without authentication')
            
            # Create tasks for parallel execution
            stamping_task = asyncio.create_task(
                self._execute_stamping_process(pdf_content, file_name, source_metadata, source_blob_url, container_name),
                name="stamping_process"
            )
            
            classification_task = asyncio.create_task(
                self._execute_classification_process(pdf_content, file_name, file_id),
                name="classification_process" 
            )
            
            logging.info("Both stamping and classification processes started in parallel")
            
            # Wait for both processes to complete
            stamping_result, classification_result = await asyncio.gather(
                stamping_task, 
                classification_task, 
                return_exceptions=True
            )
            
            logging.info("=== PARALLEL PROCESSING COMPLETED ===")
            
            # Handle any exceptions from parallel execution
            if isinstance(stamping_result, Exception):
                stamping_result = {
                    'success': False, 
                    'error': f'Stamping process exception: {str(stamping_result)}'
                }
                
            if isinstance(classification_result, Exception):
                classification_result = {
                    'success': False,
                    'error': f'Classification process exception: {str(classification_result)}'
                }
            
            logging.info(f"Stamping result: {'SUCCESS' if stamping_result.get('success') else 'FAILED'}")
            logging.info(f"Classification result: {'SUCCESS' if classification_result.get('success') else 'FAILED'}")
            
            # Determine overall success
            stamping_success = stamping_result.get('success', False)
            classification_success = classification_result.get('success', False)
            
            # Handle different success scenarios
            if stamping_success and classification_success:
                # Both succeeded - combine results and save to final destination
                return await self._handle_success_scenario(
                    stamping_result, classification_result, pdf_content, file_name, 
                    file_id, source_metadata, cloud_event, source_blob_url, container_name
                )
                
            elif stamping_success and not classification_success:
                # Stamping succeeded, classification failed
                return await self._handle_partial_success_scenario(
                    stamping_result, classification_result, pdf_content, file_name,
                    file_id, source_metadata, cloud_event, source_blob_url, container_name,
                    "classification"
                )
                
            elif not stamping_success and classification_success:
                # Classification succeeded, stamping failed  
                return await self._handle_partial_success_scenario(
                    stamping_result, classification_result, pdf_content, file_name,
                    file_id, source_metadata, cloud_event, source_blob_url, container_name,
                    "stamping"
                )
                
            else:
                # Both failed
                return await self._handle_failure_scenario(
                    stamping_result, classification_result, file_name, file_id,
                    source_metadata, cloud_event, source_blob_url, container_name
                )
                
        except Exception as e:
            return await self._handle_processing_exception(
                e, file_name, file_id, source_metadata, cloud_event, source_blob_url, container_name
            )
    
    async def _execute_stamping_process(self, pdf_content: bytes, file_name: str, 
                                      source_metadata: dict, source_blob_url: str, 
                                      container_name: str) -> dict:
        """Execute stamping process"""
        try:
            logging.info(f"[STAMPING] Starting stamping process for {file_name}")
            
            # Call stamping API
            stamped_content = await self.stamping_service.call_stamping_api(pdf_content, file_name)
            if not stamped_content:
                return {'success': False, 'error': 'Stamping API call failed'}
            
            logging.info(f"[STAMPING] Stamping API successful, stamped PDF size: {len(stamped_content) / (1024 * 1024):.2f} MB")
            
            return {
                'success': True,
                'stamped_content': stamped_content,
                'stamped_size_mb': len(stamped_content) / (1024 * 1024),
                'process': 'stamping'
            }
            
        except Exception as e:
            error_msg = f'Stamping process error: {str(e)}'
            logging.error(f"[STAMPING] {error_msg}")
            return {'success': False, 'error': error_msg, 'process': 'stamping'}
    
    async def _execute_classification_process(self, pdf_content: bytes, file_name: str, file_id: str) -> dict:
        """Execute classification process"""
        try:
            logging.info(f"[CLASSIFICATION] Starting classification process for {file_name}")
            
            # Call classification API
            classification_result = await self.classification_service.call_classification_api(pdf_content, file_name)
            if not classification_result:
                return {'success': False, 'error': 'Classification API call failed after retries'}
            
            logging.info(f"[CLASSIFICATION] Classification successful: {classification_result}")
            
            return {
                'success': True,
                'classification_data': classification_result,
                'process': 'classification'
            }
            
        except Exception as e:
            error_msg = f'Classification process error: {str(e)}'
            logging.error(f"[CLASSIFICATION] {error_msg}")
            return {'success': False, 'error': error_msg, 'process': 'classification'}
    
    async def _handle_success_scenario(self, stamping_result: dict, classification_result: dict,
                                     original_pdf_content: bytes, file_name: str, file_id: str,
                                     source_metadata: dict, cloud_event: dict, source_blob_url: str,
                                     container_name: str) -> dict:
        """Handle scenario where both stamping and classification succeeded"""
        try:
            logging.info("=== HANDLING SUCCESS SCENARIO - Both services succeeded ===")
            
            stamped_content = stamping_result.get('stamped_content')
            classification_data = classification_result.get('classification_data')
            
            # Use stamped PDF as the final content to save
            final_pdf_content = stamped_content
            
            # Upload the stamped + classified PDF to classification container
            upload_result = await self._upload_final_pdf(
                final_pdf_content, file_name, classification_data, file_id, 
                cloud_event, source_metadata, is_stamped=True
            )
            
            if not upload_result['success']:
                return {
                    'success': False,
                    'error': f'Failed to upload final PDF: {upload_result.get("error")}',
                    'stamping_result': stamping_result,
                    'classification_result': classification_result
                }
            
            # Update metadata JSON
            metadata_result = await self._update_metadata_json(
                file_id, classification_data, source_metadata, cloud_event, 
                upload_result.get('final_pdf_url', ''), is_stamped=True
            )
            
            # Update WMT database with combined results
            wmt_result = await self._update_wmt_database(
                file_id, file_name, classification_data, upload_result.get('final_pdf_url', ''),
                config.STATUS_COMPLETED, stamped=True, source_blob_url=source_blob_url
            )
            
            # Source file is preserved in splitting storage (not deleted)
            logging.info(f"Source file preserved in {container_name} container: {file_name}")
            # await self._cleanup_source_file(container_name, source_blob_url, file_name)
            
            logging.info("=== SUCCESS SCENARIO COMPLETED ===")
            
            return {
                'success': True,
                'scenario': 'both_succeeded',
                'file_id': file_id,
                'stamped': True,
                'classified': True,
                'stamping_result': stamping_result,
                'classification_result': classification_result,
                'upload_result': upload_result,
                'metadata_result': metadata_result,
                'wmt_result': wmt_result,
                'final_url': upload_result.get('final_pdf_url', ''),
                'classification_data': classification_data
            }
            
        except Exception as e:
            error_msg = f'Error in success scenario handling: {str(e)}'
            logging.error(error_msg)
            return {
                'success': False,
                'error': error_msg,
                'scenario': 'success_handling_failed'
            }
    
    async def _handle_partial_success_scenario(self, stamping_result: dict, classification_result: dict,
                                             original_pdf_content: bytes, file_name: str, file_id: str,
                                             source_metadata: dict, cloud_event: dict, source_blob_url: str,
                                             container_name: str, failed_service: str) -> dict:
        """Handle scenario where one service succeeded and one failed"""
        try:
            logging.info(f"=== HANDLING PARTIAL SUCCESS SCENARIO - {failed_service} failed ===")
            
            stamping_success = stamping_result.get('success', False)
            classification_success = classification_result.get('success', False)
            
            # Determine what content to save and how to handle it
            if stamping_success and not classification_success:
                # We have stamped PDF but no classification
                stamped_content = stamping_result.get('stamped_content')
                
                # Save stamped PDF to classification container with partial status
                upload_result = await self._upload_final_pdf(
                    stamped_content, file_name, None, file_id, cloud_event, 
                    source_metadata, is_stamped=True, is_partial=True
                )
                
                # Update WMT with exception status due to classification failure
                wmt_result = await self._update_wmt_database(
                    file_id, file_name, None, upload_result.get('final_pdf_url', ''),
                    config.STATUS_EXCEPTION, stamped=True, 
                    error_details=f"Classification failed: {classification_result.get('error')}",
                    source_blob_url=source_blob_url
                )
                
                # Move to SharePoint exception folder
                sharepoint_result = await self._move_to_sharepoint_exception(
                    source_blob_url, file_name, "Classification"
                )
                
                return {
                    'success': False,
                    'scenario': 'stamping_only',
                    'file_id': file_id,
                    'stamped': True,
                    'classified': False,
                    'error': f'Classification failed: {classification_result.get("error")}',
                    'stamping_result': stamping_result,
                    'classification_result': classification_result,
                    'upload_result': upload_result,
                    'wmt_result': wmt_result,
                    'sharepoint_result': sharepoint_result
                }
                
            else:  # classification_success and not stamping_success
                # We have classification but no stamped PDF - use original PDF
                classification_data = classification_result.get('classification_data')
                
                # Save original PDF with classification to classification container
                upload_result = await self._upload_final_pdf(
                    original_pdf_content, file_name, classification_data, file_id,
                    cloud_event, source_metadata, is_stamped=False, is_partial=True
                )
                
                # Update WMT with exception status due to stamping failure  
                wmt_result = await self._update_wmt_database(
                    file_id, file_name, classification_data, upload_result.get('final_pdf_url', ''),
                    config.STATUS_EXCEPTION, stamped=False,
                    error_details=f"Stamping failed: {stamping_result.get('error')}",
                    source_blob_url=source_blob_url
                )
                
                # Move to SharePoint exception folder
                sharepoint_result = await self._move_to_sharepoint_exception(
                    source_blob_url, file_name, "Stamping"
                )
                
                return {
                    'success': False,
                    'scenario': 'classification_only',
                    'file_id': file_id,
                    'stamped': False,
                    'classified': True,
                    'error': f'Stamping failed: {stamping_result.get("error")}',
                    'stamping_result': stamping_result,
                    'classification_result': classification_result,
                    'upload_result': upload_result,
                    'wmt_result': wmt_result,
                    'sharepoint_result': sharepoint_result,
                    'classification_data': classification_data
                }
                
        except Exception as e:
            error_msg = f'Error in partial success scenario handling: {str(e)}'
            logging.error(error_msg)
            return {
                'success': False,
                'error': error_msg,
                'scenario': 'partial_success_handling_failed'
            }
    
    async def _handle_failure_scenario(self, stamping_result: dict, classification_result: dict,
                                     file_name: str, file_id: str, source_metadata: dict,
                                     cloud_event: dict, source_blob_url: str, container_name: str) -> dict:
        """Handle scenario where both services failed"""
        try:
            logging.error("=== HANDLING FAILURE SCENARIO - Both services failed ===")
            
            # Combine error messages
            stamping_error = stamping_result.get('error', 'Unknown stamping error')
            classification_error = classification_result.get('error', 'Unknown classification error')
            combined_error = f"Stamping: {stamping_error}; Classification: {classification_error}"
            
            # Update WMT with exception status
            wmt_result = await self._update_wmt_database(
                file_id, file_name, None, "", config.STATUS_EXCEPTION,
                stamped=False, error_details=combined_error, source_blob_url=source_blob_url
            )
            
            # Move to SharePoint exception folder
            sharepoint_result = await self._move_to_sharepoint_exception(
                source_blob_url, file_name, "Processing"
            )
            
            # Send exception notification
            await APINotificationManager.send_exception_to_api(
                source_blob_url, file_name, combined_error, container_name, "Error", "Processing"
            )
            
            return {
                'success': False,
                'scenario': 'both_failed',
                'file_id': file_id,
                'error': combined_error,
                'stamping_result': stamping_result,
                'classification_result': classification_result,
                'wmt_result': wmt_result,
                'sharepoint_result': sharepoint_result
            }
            
        except Exception as e:
            error_msg = f'Error in failure scenario handling: {str(e)}'
            logging.error(error_msg)
            return {
                'success': False,
                'error': error_msg,
                'scenario': 'failure_handling_failed'
            }
    
    async def _upload_final_pdf(self, pdf_content: bytes, file_name: str, classification_data: dict,
                              file_id: str, cloud_event: dict, source_metadata: dict,
                              is_stamped: bool = False, is_partial: bool = False) -> dict:
        """Upload the final PDF to classification container with complete metadata"""
        try:
            # Prepare comprehensive metadata
            final_metadata = {
                'processed_at': datetime.utcnow().isoformat(),
                'original_filename': file_name,
                'file_id': file_id,
                'is_stamped': str(is_stamped),
                'is_classified': str(bool(classification_data)),
                'is_partial_success': str(is_partial),
                'processing_type': 'unified_parallel'
            }
            
            # Add classification metadata if available
            if classification_data:
                final_metadata['classification_category'] = str(classification_data.get('category', ''))
                final_metadata['classification_confidence'] = str(classification_data.get('confidence', ''))
                final_metadata['classification_details'] = json.dumps(classification_data)
            
            # Add source metadata
            if source_metadata:
                final_metadata.update({f'source_{k}': str(v) for k, v in source_metadata.items()})
            
            # Add cloud event info
            if cloud_event:
                final_metadata['source_event_id'] = cloud_event.get('id', '')
                final_metadata['source_event_time'] = cloud_event.get('time', '')
            
            logging.info(f'Uploading final PDF to classification container with metadata: {final_metadata}')
            
            # Upload to classification container
            upload_result = await self.blob_manager.upload_blob(
                container_name=config.CLASSIFICATION_CONTAINER,
                blob_name=file_name,
                content=pdf_content,
                metadata=final_metadata,
                content_type='application/pdf'
            )
            
            if upload_result['success']:
                # Construct final PDF URL
                account_name = config.get_storage_account_name()
                if account_name:
                    final_pdf_url = f"https://{account_name}.blob.core.windows.net/{config.CLASSIFICATION_CONTAINER}/{file_name}"
                    upload_result['final_pdf_url'] = final_pdf_url
                    
                logging.info(f'Successfully uploaded final PDF: {file_name}')
                
            return upload_result
            
        except Exception as e:
            error_msg = f'Error uploading final PDF: {str(e)}'
            logging.error(error_msg)
            return {'success': False, 'error': error_msg}
    
    async def _update_metadata_json(self, file_id: str, classification_data: dict,
                                  source_metadata: dict, cloud_event: dict, 
                                  final_pdf_url: str, is_stamped: bool = False) -> dict:
        """Update metadata JSON with combined processing results"""
        try:
            json_filename = f"{file_id}.json"
            
            # Try to load existing metadata
            try:
                json_content, json_metadata = self.blob_manager.download_blob_content_with_metadata(
                    config.METADATA_CONTAINER, json_filename
                )
                
                if json_content:
                    metadata_json = json.loads(json_content.decode('utf-8'))
                else:
                    metadata_json = {}
            except:
                metadata_json = {}
            
            # Update with unified processing results
            metadata_json.update({
                'unified_processing_timestamp': datetime.utcnow().isoformat(),
                'processing_type': 'unified_parallel',
                'is_stamped': is_stamped,
                'is_classified': bool(classification_data),
                'final_pdf_url': final_pdf_url,
                'processing_status': 'completed' if classification_data else 'partial'
            })
            
            if classification_data:
                metadata_json['classification_result'] = classification_data
                
            if source_metadata:
                metadata_json['source_blob_metadata'] = source_metadata
                
            if cloud_event:
                metadata_json['source_cloud_event'] = {
                    'id': cloud_event.get('id'),
                    'time': cloud_event.get('time'),
                    'type': cloud_event.get('type')
                }
            
            # Upload updated metadata
            updated_json_content = json.dumps(metadata_json, indent=2).encode('utf-8')
            
            upload_result = await self.blob_manager.upload_blob(
                container_name=config.METADATA_CONTAINER,
                blob_name=json_filename,
                content=updated_json_content,
                metadata={'file_id': file_id, 'updated_at': datetime.utcnow().isoformat()},
                content_type='application/json'
            )
            
            return upload_result
            
        except Exception as e:
            error_msg = f'Error updating metadata JSON: {str(e)}'
            logging.error(error_msg)
            return {'success': False, 'error': error_msg}
    
    async def _update_wmt_database(self, file_id: str, file_name: str, classification_data: dict,
                                 final_pdf_url: str, status_code: int, stamped: bool = False,
                                 error_details: str = None, source_blob_url: str = None) -> dict:
        """Update WMT database with unified processing results
        
        Args:
            file_id: Unique file identifier
            file_name: Name of the processed file
            classification_data: Classification results
            final_pdf_url: URL of the final processed PDF in classification container
            status_code: Processing status (completed or exception)
            stamped: Whether file was successfully stamped
            error_details: Error information for exception status
            source_blob_url: URL of the original source file in splitting container
        """
        try:
            if not config.TRANSACTION_URL or not file_id:
                return {'success': False, 'error': 'WMT URL or file_id not available'}
            
            current_time = datetime.utcnow().isoformat()
            
            # Prepare WMT payload using the original structure (not the simplified one I was using)
            if status_code == config.STATUS_COMPLETED:
                wmt_payload = {
                    "file_id": file_id,  # Keep as string, don't convert to int
                    "client_name": config.CLIENT_NAME,
                    "client_id": config.CLIENT_ID,
                    "process_code": config.PROCESS_CODE,
                    "org_id": config.ORG_ID,
                    "status": config.STATUS_COMPLETED,
                    "transaction_type": config.TRANSACTION_TYPE,
                    "file_type": config.FILE_TYPE,
                    "title": file_name,
                    "file_open_date": current_time,
                    "file_receive_date": current_time,
                    "file_completion_date": current_time,
                    "date_created": current_time,
                    "template_info": {
                        "system_identified_document_category": str(classification_data.get('category', '')) if classification_data else '',
                        "user_selected_document_category": "",
                        "category_confidence_score": str(classification_data.get('confidence', '')) if classification_data else '',
                        "original_bulkscan_pdf_url": source_blob_url or "",  # Source file URL in splitting container
                        "extracted_split_pdf_file_url": final_pdf_url,      # Final processed file URL in classification container
                        "stamped_split_pdf_file_url": final_pdf_url if stamped else "",  # Same as final if stamped
                        "source_container_blob_url": source_blob_url or "",   # Additional field for source URL
                        "classification_container_blob_url": final_pdf_url,  # Additional field for classification URL
                        "output_split_files_container_name": config.SOURCE_CONTAINER,
                        "stamped_documents_container_name": config.CLASSIFICATION_CONTAINER if stamped else "",
                        "document_classification_container_name": config.CLASSIFICATION_CONTAINER,
                        "split_identifiers_provided_by_user": [],
                        "classification_identifiers_provided_by_user": [],
                        "extracted_page_numbers_from_ocr": [],
                        "manually_selected_page_numbers_by_user": [],
                        "processing_status": "completed",
                        "processing_completion_time": current_time,
                        "processing_type": "unified_parallel",
                        "is_stamped": stamped
                    }
                }
            else:  # Exception status
                wmt_payload = {
                    "file_id": file_id,  # Keep as string, don't convert to int
                    "client_name": config.CLIENT_NAME,
                    "client_id": config.CLIENT_ID,
                    "process_code": config.PROCESS_CODE,
                    "org_id": config.ORG_ID,
                    "status": config.STATUS_EXCEPTION,
                    "transaction_type": config.TRANSACTION_TYPE,
                    "file_type": config.FILE_TYPE,
                    "title": file_name,
                    "file_open_date": current_time,
                    "file_receive_date": current_time,
                    "file_completion_date": current_time,
                    "date_created": current_time,
                    "output": error_details or "",
                    "template_info": {
                        "system_identified_document_category": "",
                        "user_selected_document_category": "",
                        "category_confidence_score": "",
                        "original_bulkscan_pdf_url": source_blob_url or "",      # Source file URL in splitting container
                        "extracted_split_pdf_file_url": final_pdf_url or "",     # Final processed file URL (if any)
                        "stamped_split_pdf_file_url": "",
                        "source_container_blob_url": source_blob_url or "",       # Additional field for source URL
                        "classification_container_blob_url": final_pdf_url or "", # Additional field for classification URL
                        "output_split_files_container_name": config.SOURCE_CONTAINER,
                        "stamped_documents_container_name": "",
                        "document_classification_container_name": config.CLASSIFICATION_CONTAINER,
                        "split_identifiers_provided_by_user": [],
                        "classification_identifiers_provided_by_user": [],
                        "extracted_page_numbers_from_ocr": [],
                        "manually_selected_page_numbers_by_user": [],
                        "processing_status": "exception",
                        "processing_completion_time": current_time,
                        "error_details": error_details or "",
                        "retry_attempts": "3",
                        "processing_type": "unified_parallel",
                        "is_stamped": stamped
                    }
                }
            
            logging.info(f"Updating WMT database with correct payload structure for file_id: {file_id}")
            
            # Use the AuthHelper's send_to_wmt_api method which handles upsert logic
            if self.auth_helper.is_authenticated():
                wmt_success = self.auth_helper.send_to_wmt_api(wmt_payload)
                if wmt_success:
                    logging.info(f"WMT database updated successfully for file_id: {file_id}")
                    return {'success': True, 'status_code': status_code}
                else:
                    error_msg = f"WMT API call failed for file_id: {file_id}"
                    logging.error(error_msg)
                    return {'success': False, 'error': error_msg}
            else:
                error_msg = f"Not authenticated - cannot update WMT database for file_id: {file_id}"
                logging.error(error_msg)
                return {'success': False, 'error': error_msg}
                
        except Exception as e:
            error_msg = f'Error updating WMT database: {str(e)}'
            logging.error(error_msg)
            return {'success': False, 'error': error_msg}
    
    async def _move_to_sharepoint_exception(self, source_url: str, file_name: str, service_type: str) -> dict:
        """Move file to SharePoint exception folder"""
        try:
            return APINotificationManager.move_file_to_sharepoint(source_url, file_name, service_type)
        except Exception as e:
            error_msg = f'SharePoint move error: {str(e)}'
            logging.error(error_msg)
            return {'success': False, 'error': error_msg}
    
    async def _cleanup_source_file(self, container_name: str, source_blob_url: str, file_name: str):
        """Clean up source file after successful processing - DISABLED: Files are kept in splitting storage"""
        # This method is disabled to preserve files in the splitting storage
        logging.info(f'Source file cleanup skipped (keeping file): {file_name} in container: {container_name}')
        return
        
        # Cleanup logic removed for current implementation
        #             
        # except Exception as e:
        #     logging.error(f'Error cleaning up source file {file_name}: {str(e)}')
    
    async def _handle_processing_exception(self, error: Exception, file_name: str, file_id: str,
                                         source_metadata: dict, cloud_event: dict, 
                                         source_blob_url: str, container_name: str) -> dict:
        """Handle processing exceptions"""
        error_msg = f'Unified processing exception: {str(error)}'
        logging.error(error_msg)
        
        try:
            # Update WMT with exception status
            wmt_result = await self._update_wmt_database(
                file_id, file_name, None, "", config.STATUS_EXCEPTION,
                stamped=False, error_details=error_msg, source_blob_url=source_blob_url
            )
            
            # Move to SharePoint exception folder
            sharepoint_result = await self._move_to_sharepoint_exception(
                source_blob_url, file_name, "Processing"
            )
            
            return {
                'success': False,
                'error': error_msg,
                'scenario': 'processing_exception',
                'file_id': file_id,
                'wmt_result': wmt_result,
                'sharepoint_result': sharepoint_result
            }
            
        except Exception as cleanup_error:
            logging.error(f'Error in exception handling: {str(cleanup_error)}')
            return {
                'success': False,
                'error': f'Processing and cleanup failed: {error_msg}; {str(cleanup_error)}',
                'scenario': 'exception_handling_failed'
            }
    
    async def process_queue_message(self, message_text: str, message_id: str) -> dict:
        """Process queue message with unified parallel processing"""
        try:
            logging.info(f'=== UNIFIED PARALLEL PROCESSING - Message: {message_id} ===')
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
            
            # Extract blob information
            blob_url, container_name, blob_name, file_name = CloudEventParser.extract_blob_info_from_cloudevent(event_data)
            
            if not blob_name:
                logging.error('Could not extract blob name from event')
                return {'success': False, 'error': 'Could not extract blob information'}
            
            # Validate file type
            if not FileValidator.is_pdf_file(file_name):
                logging.info(f'Skipping non-PDF file: {file_name}')
                return {'success': True, 'skipped': True, 'reason': 'Not a PDF file'}
            
            # Validate container (should be source container for unified processing)
            if not FileValidator.validate_container_for_service(container_name, config.SOURCE_CONTAINER, "unified processing"):
                return {'success': True, 'skipped': True, 'reason': f'Not in source container ({config.SOURCE_CONTAINER})'}
            
            logging.info(f'Processing PDF for unified workflow: {file_name} from container: {container_name}')
            
            # Download PDF content and metadata
            download_result = self.blob_manager.download_blob_content_from_url(blob_url, container_name, blob_name)
            if not download_result:
                error_msg = f'Failed to download PDF content for: {file_name}'
                logging.error(error_msg)
                return {'success': False, 'error': error_msg}
            
            pdf_content, source_metadata = download_result
            logging.info(f'Downloaded PDF - Size: {len(pdf_content) / (1024 * 1024):.2f} MB')
            
            # Process with unified parallel workflow
            result = await asyncio.wait_for(
                self.process_pdf_parallel(
                    pdf_content, file_name, source_metadata, blob_url, container_name, event_data
                ),
                timeout=1200.0  # 20 minute timeout for parallel processing
            )
            
            return result
            
        except asyncio.TimeoutError:
            return await ErrorHandler.handle_timeout_error(
                file_name if 'file_name' in locals() else 'unknown_file',
                1200,
                source_metadata.get('file_id', '') if 'source_metadata' in locals() and source_metadata else '',
                blob_url if 'blob_url' in locals() else '',
                container_name if 'container_name' in locals() else '',
                "Unified Processing"
            )
        except Exception as e:
            return await ErrorHandler.handle_processing_error(
                e,
                file_name if 'file_name' in locals() else 'unknown_file',
                source_metadata.get('file_id', '') if 'source_metadata' in locals() and source_metadata else '',
                blob_url if 'blob_url' in locals() else '',
                container_name if 'container_name' in locals() else '',
                "Unified Processing"
            )


# Create unified processor instance
unified_processor = UnifiedDocumentProcessor()