"""
Document Processing Azure Function App
Processes documents through stamping and classification APIs, then updates WMT database.
"""
import logging
import json
import asyncio
import aiohttp
import requests
import os
import uuid
import tempfile
import io
from datetime import datetime
from PyPDF2 import PdfReader, PdfWriter
import azure.functions as func
from azure.storage.blob import BlobServiceClient, ContentSettings

# Import configuration
from config import config

# Configure logging
logging.basicConfig(level=logging.INFO)

# Create the Function App
app = func.FunctionApp()

@app.function_name(name="processDocumentFixed")
@app.queue_trigger(arg_name="msg", queue_name=config.STAMPING_QUEUE_NAME, connection="AzureWebJobsStorage")
def process_document_fixed(msg: func.QueueMessage):
    """Process document through stamping, classification, and WMT update"""
    try:
        logging.info(f'=== PROCESSING DOCUMENT - Message: {msg.id} ===')
        
        # Get message content
        message_text = msg.get_body().decode('utf-8')
        logging.info(f'Queue message: {message_text}')
        
        # Parse CloudEvent message
        try:
            event_data = json.loads(message_text)
            blob_url = event_data.get('subject', '')
            
            # Extract container and file info
            if '/blobs/' in blob_url:
                parts = blob_url.split('/blobs/')
                container_name = parts[0].split('/')[-1]
                blob_name = parts[1]
                file_name = blob_name.split('/')[-1]
            else:
                logging.error('Invalid blob URL format')
                return
                
        except Exception as e:
            logging.error(f'Failed to parse message: {str(e)}')
            return
        
        # Validate file is PDF
        if not file_name.lower().endswith('.pdf'):
            logging.info(f'Skipping non-PDF file: {file_name}')
            return
        
        # Validate source container
        if container_name != config.SOURCE_CONTAINER:
            logging.info(f'Skipping file from non-source container: {container_name}')
            return
        
        logging.info(f'Processing PDF: {file_name} from {container_name}')
        
        # Get blob metadata to retrieve file_id
        try:
            blob_service_client = BlobServiceClient.from_connection_string(config.AZURE_WEB_JOBS_STORAGE)
            blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
            blob_properties = blob_client.get_blob_properties()
            blob_metadata = blob_properties.metadata
            
            file_id = blob_metadata.get('file_id', '')
            if not file_id:
                # Generate new UUID as file_id if not present in metadata
                file_id = str(uuid.uuid4())
                logging.warning(f"No file_id found in blob metadata for {file_name}")
                logging.info(f"Generated new UUID as file_id: {file_id}")
            else:
                logging.info(f"Retrieved file_id from metadata: {file_id}")
            
        except Exception as e:
            logging.error(f"Failed to get blob metadata: {str(e)}")
            return
        
        # Run async processing
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        
        try:
            result = loop.run_until_complete(
                process_pdf_with_both_apis(blob_url, file_name, container_name, file_id, blob_name)
            )
            
            if result['success']:
                logging.info(f"=== DOCUMENT PROCESSING COMPLETED SUCCESSFULLY ===")
                logging.info(f"File: {file_name}")
                logging.info(f"Stamped: {result.get('stamped', False)}")
                logging.info(f"Classified: {result.get('classified', False)}")
                logging.info(f"Final URL: {result.get('final_url', 'N/A')}")
                if result.get('classification_data'):
                    cat_data = result['classification_data']
                    logging.info(f"Category: {cat_data.get('category', 'N/A')}")
                    logging.info(f"Subcategory: {cat_data.get('subcategory', 'N/A')}")
                    logging.info(f"Confidence: {cat_data.get('confidence', 'N/A')}")
                    logging.info(f"Verdict: {cat_data.get('verdict', 'N/A')}")
                else:
                    logging.warning("No classification data available")
            else:
                logging.error(f"=== DOCUMENT PROCESSING FAILED ===")
                logging.error(f"Error: {result.get('error', 'Unknown error')}")
                
        finally:
            loop.close()
            
    except Exception as e:
        logging.error(f'Document processing error: {str(e)}')


async def process_pdf_with_both_apis(blob_url: str, file_name: str, container_name: str, file_id: str, blob_name: str) -> dict:
    """Process PDF through stamping and classification APIs"""
    try:
        # Download existing transaction JSON from jsonfiles container
        existing_transaction = await download_existing_transaction(file_id)
        if not existing_transaction:
            logging.warning(f"No existing transaction found for file_id: {file_id}, will create new one")
        else:
            logging.info(f"Retrieved existing transaction for file_id: {file_id}")
        
        # Construct source PDF URL from splitting storage
        blob_service_client = BlobServiceClient.from_connection_string(config.AZURE_WEB_JOBS_STORAGE)
        source_blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
        source_pdf_url = source_blob_client.url
        logging.info(f"Source PDF URL: {source_pdf_url}")
        
        # Download PDF from blob storage
        pdf_content = await download_blob(container_name, blob_name)
        if not pdf_content:
            return {'success': False, 'error': 'Failed to download PDF'}
        
        logging.info(f"Downloaded PDF: {len(pdf_content) / (1024 * 1024):.2f} MB")
        
        # Call both APIs in parallel
        stamping_task = call_stamping_api(pdf_content, file_name)
        classification_task = call_classification_api_with_chunking(pdf_content, file_name)
        
        logging.info("Calling stamping and classification APIs...")
        stamped_content, classification_data = await asyncio.gather(
            stamping_task, classification_task, return_exceptions=True
        )
        
        # Handle API results
        stamping_success = not isinstance(stamped_content, Exception) and stamped_content is not None
        classification_success = not isinstance(classification_data, Exception) and classification_data is not None
        
        if isinstance(stamped_content, Exception):
            logging.error(f"Stamping API failed: {str(stamped_content)}")
            stamped_content = None
            
        if isinstance(classification_data, Exception):
            logging.error(f"Classification API failed: {str(classification_data)}")
            classification_data = None
        
        logging.info(f"API Results - Stamping: {'SUCCESS' if stamping_success else 'FAILED'}, "
                    f"Classification: {'SUCCESS' if classification_success else 'FAILED'}")
        
        # Log classification data if available
        if classification_success and classification_data:
            logging.info(f"PARSED Classification Data:")
            logging.info(f"  Category: {classification_data.get('category', 'N/A')}")
            logging.info(f"  Subcategory: {classification_data.get('subcategory', 'N/A')}")
            logging.info(f"  Confidence: {classification_data.get('confidence', 'N/A')}")
            logging.info(f"  Verdict: {classification_data.get('verdict', 'N/A')}")
        
        # 4. Determine final PDF content (prefer stamped if available)
        final_pdf_content = stamped_content if stamping_success else pdf_content
        
        # 5. Upload final PDF to classification storage
        final_url = await upload_final_pdf(final_pdf_content, file_name, classification_data, stamping_success)
        if not final_url:
            return {'success': False, 'error': 'Failed to upload final PDF'}
        
        # 6. Call extraction API with the final PDF content
        logging.info(f"Calling extraction API with PDF content")
        extraction_data = await call_extraction_api(final_pdf_content, file_name, classification_data)
        if extraction_data:
            logging.info(f"✅ Extraction data received: {extraction_data}")
        else:
            logging.warning("⚠️ No extraction data received from API")
        
        # 7. Update WMT database with existing transaction, file_id, extraction data, and source PDF URL
        wmt_success = await update_wmt_database(
            file_name, classification_data, final_url, 
            stamping_success, classification_success, file_id, existing_transaction, extraction_data, source_pdf_url
        )
        
        return {
            'success': True,
            'stamped': stamping_success,
            'classified': classification_success,
            'final_url': final_url,
            'classification_data': classification_data,
            'wmt_updated': wmt_success
        }
        
    except Exception as e:
        return {'success': False, 'error': f'Processing error: {str(e)}'}


async def download_blob(container_name: str, blob_name: str) -> bytes:
    """Download PDF from blob storage"""
    try:
        blob_service_client = BlobServiceClient.from_connection_string(config.AZURE_WEB_JOBS_STORAGE)
        blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
        
        blob_data = blob_client.download_blob()
        return blob_data.readall()
        
    except Exception as e:
        logging.error(f'Blob download error: {str(e)}')
        return None


async def download_existing_transaction(file_id: str) -> dict:
    """Download existing transaction JSON from jsonfiles container"""
    try:
        blob_service_client = BlobServiceClient.from_connection_string(config.AZURE_WEB_JOBS_STORAGE)
        json_blob_name = f"{file_id}.json"
        blob_client = blob_service_client.get_blob_client(
            container=config.METADATA_CONTAINER,  # jsonfiles container
            blob=json_blob_name
        )
        
        # Check if blob exists
        if not blob_client.exists():
            logging.warning(f"Transaction JSON not found: {json_blob_name}")
            return None
        
        # Download and parse JSON
        blob_data = blob_client.download_blob()
        json_content = blob_data.readall().decode('utf-8')
        transaction_data = json.loads(json_content)
        
        logging.info(f"Successfully downloaded transaction JSON: {json_blob_name}")
        return transaction_data
        
    except Exception as e:
        logging.error(f'Failed to download transaction JSON for file_id {file_id}: {str(e)}')
        return None


async def call_stamping_api(pdf_content: bytes, file_name: str) -> bytes:
    """Call stamping API - only stamps first page for efficiency"""
    try:
        logging.info(f"Calling stamping API for: {file_name}")
        
        # For large PDFs, extract only first page for stamping
        file_size_mb = len(pdf_content) / (1024 * 1024)
        if file_size_mb > 10:  # If larger than 10MB, extract first page only
            logging.info(f"Large PDF ({file_size_mb:.2f} MB), extracting first page for stamping")
            
            # Save to temp file
            with tempfile.NamedTemporaryFile(suffix='.pdf', delete=False) as temp_full:
                temp_full.write(pdf_content)
                temp_full_path = temp_full.name
            
            try:
                # Extract first page
                reader = PdfReader(temp_full_path)
                writer = PdfWriter()
                writer.add_page(reader.pages[0])
                
                # Save first page to temp file
                with tempfile.NamedTemporaryFile(suffix='.pdf', delete=False) as temp_first:
                    temp_first_path = temp_first.name
                    writer.write(temp_first)
                
                # Read first page content
                with open(temp_first_path, 'rb') as f:
                    first_page_content = f.read()
                
                # Stamp first page only
                data = aiohttp.FormData()
                data.add_field('file', first_page_content, filename=file_name, content_type='application/pdf')
                data.add_field('shape', config.STAMP_SHAPE)
                data.add_field('line1', config.STAMP_LINE1)
                data.add_field('line2', config.STAMP_LINE2)
                
                timeout = aiohttp.ClientTimeout(total=config.STAMPING_API_TIMEOUT)
                
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.post(config.STAMPING_API_URL, data=data) as response:
                        if response.status == 200:
                            stamped_first_page = await response.read()
                            logging.info(f"Stamping API success for first page: {len(stamped_first_page)} bytes")
                            
                            # Merge stamped first page back with rest of PDF
                            stamped_reader = PdfReader(io.BytesIO(stamped_first_page))
                            final_writer = PdfWriter()
                            
                            # Add stamped first page
                            final_writer.add_page(stamped_reader.pages[0])
                            
                            # Add remaining pages from original
                            for page_num in range(1, len(reader.pages)):
                                final_writer.add_page(reader.pages[page_num])
                            
                            # Write final PDF to bytes
                            output_buffer = io.BytesIO()
                            final_writer.write(output_buffer)
                            final_content = output_buffer.getvalue()
                            
                            logging.info(f"Merged stamped first page with remaining pages: {len(final_content)} bytes")
                            return final_content
                        else:
                            error_text = await response.text()
                            raise Exception(f'Stamping API error {response.status}: {error_text}')
                            
            finally:
                # Cleanup temp files
                if os.path.exists(temp_full_path):
                    os.unlink(temp_full_path)
                if os.path.exists(temp_first_path):
                    os.unlink(temp_first_path)
        else:
            # For small PDFs, stamp entire document
            data = aiohttp.FormData()
            data.add_field('file', pdf_content, filename=file_name, content_type='application/pdf')
            data.add_field('shape', config.STAMP_SHAPE)
            data.add_field('line1', config.STAMP_LINE1)
            data.add_field('line2', config.STAMP_LINE2)
            
            timeout = aiohttp.ClientTimeout(total=config.STAMPING_API_TIMEOUT)
            
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(config.STAMPING_API_URL, data=data) as response:
                    if response.status == 200:
                        content = await response.read()
                        logging.info(f"Stamping API success: {len(content)} bytes")
                        return content
                    else:
                        error_text = await response.text()
                        raise Exception(f'Stamping API error {response.status}: {error_text}')
                    
    except Exception as e:
        logging.error(f'Stamping API call failed: {str(e)}')
        raise e


def get_dynamic_chunk_size(pdf_path: str, min_size: int = None, max_size: int = None) -> int:
    """Calculate optimal chunk size based on PDF characteristics"""
    try:
        min_size = min_size or config.MIN_CHUNK_PAGES
        max_size = max_size or config.MAX_CHUNK_PAGES
        
        file_size = os.path.getsize(pdf_path)
        reader = PdfReader(pdf_path)
        total_pages = len(reader.pages)
        
        if total_pages == 0:
            return min_size
            
        avg_page_size = file_size / total_pages
        est_pages_per_chunk = int(config.MAX_CHUNK_SIZE_BYTES // avg_page_size)
        chunk_size = max(min_size, min(est_pages_per_chunk, max_size))
        
        logging.info(f"PDF Analysis: {total_pages} pages, {file_size / (1024*1024):.2f} MB")
        logging.info(f"Average page size: {avg_page_size / 1024:.2f} KB")
        logging.info(f"Calculated chunk size: {chunk_size} pages")
        
        return chunk_size
        
    except Exception as e:
        logging.error(f"Error calculating chunk size: {str(e)}")
        return min_size or config.MIN_CHUNK_PAGES


def split_pdf_to_chunks(pdf_path: str):
    """Split PDF into chunks for processing large files"""
    try:
        reader = PdfReader(pdf_path)
        total_pages = len(reader.pages)
        chunk_size = get_dynamic_chunk_size(pdf_path)
        
        logging.info(f"Splitting PDF into chunks of {chunk_size} pages each")
        
        for start in range(0, total_pages, chunk_size):
            end = min(start + chunk_size, total_pages)
            writer = PdfWriter()
            
            # Add pages to chunk
            for i in range(start, end):
                page = reader.pages[i]
                
                # Rotate landscape pages to portrait for better processing
                if float(page.mediabox.width) > float(page.mediabox.height):
                    page = page.rotate(-90)
                
                writer.add_page(page)
            
            # Create temporary file for chunk
            if len(writer.pages) > 0:
                temp_fd, temp_path = tempfile.mkstemp(suffix='.pdf', prefix='chunk_')
                try:
                    with os.fdopen(temp_fd, 'wb') as f:
                        writer.write(f)
                    
                    logging.info(f"Created chunk: pages {start + 1}-{end} -> {temp_path}")
                    yield temp_path, start + 1, end
                    
                finally:
                    # Cleanup will be done by caller
                    pass
            else:
                logging.warning(f"No pages written for chunk {start+1}-{end}")
                
    except Exception as e:
        logging.error(f"Error splitting PDF into chunks: {str(e)}")
        raise e


async def process_pdf_chunk_classification(chunk_path: str, start_page: int, end_page: int, original_filename: str) -> dict:
    """Process a PDF chunk through classification API"""
    try:
        logging.info(f"Processing chunk: pages {start_page}-{end_page} of {original_filename}")
        
        # Read chunk content
        with open(chunk_path, 'rb') as f:
            chunk_content = f.read()
        
        # Create chunk filename for API
        chunk_filename = f"{original_filename}_chunk_{start_page}_{end_page}.pdf"
        
        # Call classification API with chunk
        timeout = aiohttp.ClientTimeout(total=config.CLASSIFICATION_API_TIMEOUT)
        
        async with aiohttp.ClientSession(timeout=timeout) as session:
            data = aiohttp.FormData()
            data.add_field('file', chunk_content, filename=chunk_filename, content_type='application/pdf')
            
            async with session.post(config.CLASSIFICATION_API_URL, data=data) as response:
                if response.status == 200:
                    raw_result = await response.json()
                    logging.info(f"Classification API success for chunk {start_page}-{end_page}")
                    
                    # Parse the classification response
                    parsed_result = parse_classification_response_fixed(raw_result)
                    if parsed_result:
                        parsed_result['chunk_info'] = {
                            'start_page': start_page,
                            'end_page': end_page,
                            'total_pages': end_page - start_page + 1
                        }
                    
                    return parsed_result
                else:
                    error_text = await response.text()
                    raise Exception(f'Classification API error for chunk {start_page}-{end_page}: {response.status} - {error_text}')
                    
    except Exception as e:
        logging.error(f'Classification chunk processing failed for pages {start_page}-{end_page}: {str(e)}')
        raise e
    finally:
        # Cleanup temporary chunk file
        try:
            if os.path.exists(chunk_path):
                os.remove(chunk_path)
                logging.info(f"Cleaned up chunk file: {chunk_path}")
        except Exception as cleanup_error:
            logging.warning(f"Failed to cleanup chunk file {chunk_path}: {str(cleanup_error)}")


async def call_classification_api_with_chunking(pdf_content: bytes, file_name: str) -> dict:
    """Call classification API with PDF chunking for large files"""
    try:
        # Check if file is large enough to require chunking
        file_size_mb = len(pdf_content) / (1024 * 1024)
        logging.info(f"PDF file size: {file_size_mb:.2f} MB")
        
        if file_size_mb <= config.MAX_CHUNK_SIZE_MB:
            # File is small enough, process normally
            logging.info("File size is within limits, processing without chunking")
            return await call_classification_api_fixed(pdf_content, file_name)
        
        # File is large, use chunking
        logging.info(f"File size ({file_size_mb:.2f} MB) exceeds limit ({config.MAX_CHUNK_SIZE_MB} MB), using chunking")
        
        # Save PDF to temporary file for chunking
        temp_fd, temp_pdf_path = tempfile.mkstemp(suffix='.pdf', prefix='original_')
        try:
            with os.fdopen(temp_fd, 'wb') as f:
                f.write(pdf_content)
            
            # Split PDF and process chunks
            chunk_results = []
            chunk_count = 0
            
            for chunk_path, start_page, end_page in split_pdf_to_chunks(temp_pdf_path):
                try:
                    chunk_result = await process_pdf_chunk_classification(
                        chunk_path, start_page, end_page, file_name
                    )
                    if chunk_result:
                        chunk_results.append(chunk_result)
                        chunk_count += 1
                    
                except Exception as chunk_error:
                    logging.error(f"Failed to process chunk {start_page}-{end_page}: {str(chunk_error)}")
                    # Continue with other chunks
            
            # Combine results from all chunks
            if chunk_results:
                combined_result = combine_chunk_classification_results(chunk_results, file_name)
                logging.info(f"Successfully processed {chunk_count} chunks, combined results")
                return combined_result
            else:
                raise Exception("No chunks were successfully processed")
                
        finally:
            # Cleanup original temporary file
            try:
                if os.path.exists(temp_pdf_path):
                    os.remove(temp_pdf_path)
                    logging.info(f"Cleaned up original temp file: {temp_pdf_path}")
            except Exception as cleanup_error:
                logging.warning(f"Failed to cleanup temp file {temp_pdf_path}: {str(cleanup_error)}")
                
    except Exception as e:
        logging.error(f'Classification with chunking failed: {str(e)}')
        raise e


def combine_chunk_classification_results(chunk_results: list, original_filename: str) -> dict:
    """Combine classification results from multiple chunks"""
    try:
        if not chunk_results:
            return None
        
        # Use the first chunk's result as base, but combine information
        primary_result = chunk_results[0].copy()
        
        # Combine chunk information
        total_pages = sum(chunk.get('chunk_info', {}).get('total_pages', 0) for chunk in chunk_results)
        chunk_details = []
        
        for chunk in chunk_results:
            chunk_info = chunk.get('chunk_info', {})
            chunk_details.append({
                'pages': f"{chunk_info.get('start_page', 0)}-{chunk_info.get('end_page', 0)}",
                'category': chunk.get('category', ''),
                'confidence': chunk.get('confidence', 0)
            })
        
        # Update result with combined information
        primary_result['file_name'] = original_filename
        primary_result['processing_method'] = 'chunked'
        primary_result['total_chunks'] = len(chunk_results)
        primary_result['total_pages_processed'] = total_pages
        primary_result['chunk_details'] = chunk_details
        
        # Calculate average confidence if multiple chunks
        if len(chunk_results) > 1:
            confidences = [chunk.get('confidence', 0) for chunk in chunk_results if chunk.get('confidence', 0) > 0]
            if confidences:
                avg_confidence = sum(confidences) / len(confidences)
                primary_result['average_confidence'] = avg_confidence
                primary_result['confidence_note'] = f"Average of {len(confidences)} chunks"
        
        logging.info(f"Combined results from {len(chunk_results)} chunks:")
        logging.info(f"  - Primary category: {primary_result.get('category', 'N/A')}")
        logging.info(f"  - Primary confidence: {primary_result.get('confidence', 'N/A')}")
        logging.info(f"  - Total pages: {total_pages}")
        
        return primary_result
        
    except Exception as e:
        logging.error(f"Error combining chunk results: {str(e)}")
        return chunk_results[0] if chunk_results else None


async def call_classification_api_fixed(pdf_content: bytes, file_name: str) -> dict:
    """Call classification API with retry logic for timeouts"""
    max_retries = 3
    retry_count = 0
    base_timeout = config.CLASSIFICATION_API_TIMEOUT
    
    while retry_count < max_retries:
        try:
            logging.info(f"Calling classification API for: {file_name} (attempt {retry_count + 1}/{max_retries})")
            
            # Increase timeout progressively with retries
            timeout_seconds = base_timeout * (retry_count + 1)
            timeout = aiohttp.ClientTimeout(total=timeout_seconds)
            
            async with aiohttp.ClientSession(timeout=timeout) as session:
                data = aiohttp.FormData()
                data.add_field('file', pdf_content, filename=file_name, content_type='application/pdf')
                
                async with session.post(config.CLASSIFICATION_API_URL, data=data) as response:
                    if response.status == 200:
                        raw_result = await response.json()
                        parsed_result = parse_classification_response_fixed(raw_result)
                        return parsed_result
                    elif response.status == 504:
                        # Gateway timeout - retry
                        retry_count += 1
                        if retry_count >= max_retries:
                            error_text = await response.text()
                            raise Exception(f'Classification API error {response.status}: {error_text}')
                        logging.warning(f"Classification API timeout (504), retrying in {2 ** retry_count} seconds...")
                        await asyncio.sleep(2 ** retry_count)  # Exponential backoff
                        continue
                    else:
                        error_text = await response.text()
                        raise Exception(f'Classification API error {response.status}: {error_text}')
                        
        except asyncio.TimeoutError:
            retry_count += 1
            if retry_count >= max_retries:
                raise Exception(f'Classification API timeout after {max_retries} attempts')
            logging.warning(f"Classification API request timeout, retrying in {2 ** retry_count} seconds...")
            await asyncio.sleep(2 ** retry_count)  # Exponential backoff
        except Exception as e:
            # For non-timeout errors, don't retry
            if '504' not in str(e) and 'timeout' not in str(e).lower():
                logging.error(f'Classification API call failed: {str(e)}')
                raise e
            # For timeout-related errors, retry
            retry_count += 1
            if retry_count >= max_retries:
                logging.error(f'Classification API call failed after {max_retries} attempts: {str(e)}')
                raise e
            logging.warning(f"Classification API error (timeout-related), retrying in {2 ** retry_count} seconds...")
            await asyncio.sleep(2 ** retry_count)
    
    raise Exception(f'Classification API failed after {max_retries} retry attempts')


def parse_classification_response_fixed(raw_response: dict) -> dict:
    """Parse classification API response to extract relevant data - handles both old and new formats"""
    try:
        if not raw_response or 'json' not in raw_response:
            logging.warning("No 'json' key found in classification response")
            return None
        
        json_data = raw_response['json']
        if not json_data or not isinstance(json_data, list) or len(json_data) == 0:
            logging.warning("No classification data found in response")
            return None
        
        classification_item = json_data[0]
        
        # Handle new format: Predicted Category can be dict or string
        predicted_category = classification_item.get('Predicted Category', '')
        if isinstance(predicted_category, dict):
            # New format: {"Court Summons and Complaints (Accepted)": 95, "Hearing Notices": 95}
            # Get all categories as comma-separated string
            categories = list(predicted_category.keys())
            category = ', '.join(categories)
            # Get highest confidence score
            confidence = max(predicted_category.values()) if predicted_category else 0
        else:
            # Old format: simple string
            category = predicted_category
            # Try to parse confidence from verdict for old format
            verdict = classification_item.get('Evaluation Verdict', '')
            confidence = 0
            try:
                if verdict and '/' in verdict:
                    confidence = float(verdict.split('/')[0])
            except (ValueError, IndexError):
                logging.warning(f"Could not parse confidence from verdict: {verdict}")
        
        # Handle new format: Predicted Subcategory can be list or string
        predicted_subcategory = classification_item.get('Predicted Subcategory', '')
        if isinstance(predicted_subcategory, list):
            # New format: ["Conciliation Court Summons", "Notice of Remote Zoom Hearing"]
            subcategory = ', '.join(predicted_subcategory)
        else:
            # Old format: simple string
            subcategory = predicted_subcategory
        
        # Create verdict string from confidence for consistency
        verdict = f"{int(confidence)}/100" if confidence > 0 else classification_item.get('Evaluation Verdict', '')
        
        # Create normalized result
        normalized_result = {
            'category': category,
            'subcategory': subcategory,
            'confidence': confidence,
            'verdict': verdict,
            'file_name': classification_item.get('File Name', ''),
            'project': classification_item.get('Project', ''),
            'evaluation_notes': classification_item.get('LLM Evaluation Notes', '') or classification_item.get('Evaluation Notes', ''),
            'classifier_reasoning': classification_item.get('Classifier Reasoning', ''),
            'classifier_keywords': classification_item.get('Classifier Keywords', ''),
            'predicted_category_details': predicted_category if isinstance(predicted_category, dict) else None,
            'candidate_category': classification_item.get('Candidate Category', {}),
            'raw_response': raw_response
        }
        
        logging.info(f"Classification: {category} / {subcategory} (confidence: {confidence})")
        return normalized_result
        
    except Exception as e:
        logging.error(f"Error parsing classification response: {str(e)}")
        return None


async def call_extraction_api(pdf_content: bytes, file_name: str, classification_data: dict = None) -> dict:
    """Call extraction API to extract document information"""
    try:
        logging.info(f"Calling extraction API for: {file_name}")
        
        # Determine category for extraction API
        # Use first classified category if available, otherwise use "Others"
        category = "Others"
        if classification_data:
            # Get first category from classification result
            cat_text = classification_data.get('category', '')
            if cat_text:
                # If multiple categories are comma-separated, use the first one
                category = cat_text.split(',')[0].strip()
        
        logging.info(f"Extraction API - Category: {category}")
        logging.info(f"Extraction API - File size: {len(pdf_content) / (1024 * 1024):.2f} MB")
        
        timeout = aiohttp.ClientTimeout(total=config.EXTRACTION_API_TIMEOUT)
        
        async with aiohttp.ClientSession(timeout=timeout) as session:
            # Prepare form data with category and PDF file content (like Postman)
            data = aiohttp.FormData()
            data.add_field('Category', category)  # Note: Capital 'C' as shown in Postman
            data.add_field('file', pdf_content, filename=file_name, content_type='application/pdf')
            
            logging.info(f"Sending extraction API request to: {config.EXTRACTION_API_URL}")
            
            async with session.post(config.EXTRACTION_API_URL, data=data) as response:
                if response.status == 200:
                    extraction_result = await response.json()
                    logging.info(f"✅ Extraction API successful for {file_name}")
                    logging.info(f"Extracted data: {extraction_result}")
                    return extraction_result
                else:
                    error_text = await response.text()
                    logging.warning(f"Extraction API error {response.status}: {error_text}")
                    return None
                    
    except asyncio.TimeoutError:
        logging.warning(f"Extraction API timeout for {file_name}")
        return None
    except Exception as e:
        logging.error(f"Extraction API call failed: {str(e)}")
        return None


async def upload_final_pdf(pdf_content: bytes, file_name: str, classification_data: dict, is_stamped: bool) -> str:
    """Upload final PDF to classification storage"""
    try:
        # Helper function to sanitize metadata values (remove non-latin-1 characters)
        def sanitize_metadata(value: str) -> str:
            """Remove characters that can't be encoded in latin-1"""
            if not value:
                return ''
            try:
                # Replace common problematic characters
                value = value.replace('\u2019', "'")  # Right single quotation mark
                value = value.replace('\u2018', "'")  # Left single quotation mark
                value = value.replace('\u201c', '"')  # Left double quotation mark
                value = value.replace('\u201d', '"')  # Right double quotation mark
                value = value.replace('\u2013', '-')  # En dash
                value = value.replace('\u2014', '-')  # Em dash
                value = value.replace('\u2026', '...')  # Horizontal ellipsis
                
                # Try to encode to latin-1, replace any remaining problematic characters
                return value.encode('latin-1', errors='replace').decode('latin-1')
            except Exception:
                # If all else fails, use ASCII-safe encoding
                return value.encode('ascii', errors='replace').decode('ascii')
        
        # Prepare metadata
        metadata = {
            'processed_at': datetime.utcnow().isoformat(),
            'original_filename': file_name,
            'stamped': str(is_stamped),
            'processing_type': 'unified_stamping_and_classification'
        }
        
        # Add classification data to metadata with sanitization
        if classification_data:
            metadata['category'] = sanitize_metadata(classification_data.get('category', ''))
            metadata['subcategory'] = sanitize_metadata(classification_data.get('subcategory', ''))
            metadata['confidence'] = str(classification_data.get('confidence', ''))
            metadata['verdict'] = sanitize_metadata(classification_data.get('verdict', ''))
            metadata['evaluation_notes'] = sanitize_metadata(classification_data.get('evaluation_notes', ''))
        
        logging.info(f"Prepared metadata for upload: {list(metadata.keys())}")
        
        # Upload to classification container
        blob_service_client = BlobServiceClient.from_connection_string(config.AZURE_WEB_JOBS_STORAGE)
        blob_client = blob_service_client.get_blob_client(
            container=config.CLASSIFICATION_CONTAINER, 
            blob=file_name
        )
        
        # Check file size to determine upload method
        file_size_mb = len(pdf_content) / (1024 * 1024)
        
        # For large files (>50MB), use block blob upload (chunked)
        if file_size_mb > 50:
            logging.info(f"Large file ({file_size_mb:.2f} MB), using block blob upload")
            max_retries = 3
            retry_count = 0
            
            while retry_count < max_retries:
                try:
                    # Upload in blocks (4MB chunks)
                    block_size = 4 * 1024 * 1024  # 4MB blocks
                    block_list = []
                    
                    for i in range(0, len(pdf_content), block_size):
                        block_id = f"{i:08d}"
                        block_data = pdf_content[i:i + block_size]
                        
                        # Upload block with timeout
                        blob_client.stage_block(
                            block_id=block_id,
                            data=block_data,
                            timeout=300  # 5 minutes per block
                        )
                        block_list.append(block_id)
                        
                        if (i // block_size + 1) % 10 == 0:  # Log progress every 10 blocks
                            progress = ((i + block_size) / len(pdf_content)) * 100
                            logging.info(f"Upload progress: {progress:.1f}%")
                    
                    # Commit all blocks with metadata
                    blob_client.commit_block_list(
                        block_list,
                        metadata=metadata,
                        content_settings=ContentSettings(content_type='application/pdf'),
                        timeout=120
                    )
                    
                    logging.info(f"Block blob upload completed: {len(block_list)} blocks with metadata")
                    logging.info(f"Metadata set: {list(metadata.keys())}")
                    break  # Success, exit retry loop
                    
                except Exception as upload_error:
                    retry_count += 1
                    if retry_count >= max_retries:
                        raise  # Re-raise after max retries
                    logging.warning(f"Block upload attempt {retry_count} failed: {str(upload_error)}, retrying...")
                    await asyncio.sleep(2 ** retry_count)  # Exponential backoff
        else:
            # For smaller files, use single upload with retry
            max_retries = 3
            retry_count = 0
            upload_timeout = 600  # 10 minutes
            
            while retry_count < max_retries:
                try:
                    blob_client.upload_blob(
                        pdf_content, 
                        overwrite=True,
                        metadata=metadata,
                        content_settings=ContentSettings(content_type='application/pdf'),
                        timeout=upload_timeout
                    )
                    logging.info(f"Single blob upload completed with metadata")
                    logging.info(f"Metadata set: {list(metadata.keys())}")
                    break  # Success, exit retry loop
                except Exception as upload_error:
                    retry_count += 1
                    if retry_count >= max_retries:
                        raise  # Re-raise after max retries
                    logging.warning(f"Upload attempt {retry_count} failed: {str(upload_error)}, retrying...")
                    await asyncio.sleep(2 ** retry_count)  # Exponential backoff
        
        final_url = blob_client.url
        logging.info(f"Uploaded final PDF: {final_url}")
        return final_url
        
    except Exception as e:
        logging.error(f'Final PDF upload error: {str(e)}')
        return None


async def update_wmt_database(file_name: str, classification_data: dict, final_url: str, 
                            stamped: bool, classified: bool, file_id: str, existing_transaction: dict = None, 
                            extraction_data: dict = None, source_pdf_url: str = None) -> bool:
    """Update existing WMT transaction with new classification data, or create new if none exists"""
    try:
        if not config.TRANSACTION_URL:
            logging.info("WMT API not configured, skipping database update")
            return True
        
        # Login to WMT API
        logging.info(f"Attempting WMT login to: {config.LOGIN_URL}")
        login_payload = {
            'EmailAddress': config.LOGIN_EMAIL,
            'Password': config.LOGIN_PASSWORD
        }
        logging.info(f"Login email: {config.LOGIN_EMAIL}")
        
        login_response = requests.post(
            config.LOGIN_URL,
            json=login_payload,
            headers={'Content-Type': 'application/json'},
            timeout=30
        )
        
        if login_response.status_code != 200:
            logging.error(f"WMT login failed: {login_response.status_code}")
            logging.error(f"Response body: {login_response.text}")
            logging.error(f"Request payload: {login_payload}")
            return False
        
        # Parse the response
        try:
            response_data = login_response.json()
            logging.info(f"WMT login successful")
        except Exception as e:
            logging.error(f"Failed to parse WMT login response as JSON: {str(e)}")
            logging.error(f"Response text: {login_response.text}")
            return False
        
        # Extract token from nested structure: data.tokens.accessToken
        token = None
        if 'data' in response_data and isinstance(response_data['data'], dict):
            tokens = response_data['data'].get('tokens', {})
            if isinstance(tokens, dict):
                # Try different token types in order of preference
                token = tokens.get('accessToken') or tokens.get('idToken') or tokens.get('token')
        
        # Fallback: try top-level token fields
        if not token:
            token = response_data.get('token') or response_data.get('Token') or response_data.get('accessToken')
        
        if not token:
            logging.error("No token received from WMT login")
            logging.error(f"Response structure: {response_data}")
            return False
        
        logging.info("✅ WMT authentication successful")
        
        # Get current datetime
        current_datetime = datetime.utcnow().isoformat()
        
        # Dump existing transaction to local JSON file for validation (before update)
        # if existing_transaction:
        #     try:
        #         validation_file_name = f"{file_id}_existing_payload_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.json"
        #         validation_file_path = os.path.join(os.getcwd(), validation_file_name)
        #         
        #         existing_json = json.dumps(existing_transaction, indent=2, default=str)
        #         with open(validation_file_path, 'w', encoding='utf-8') as f:
        #             f.write(existing_json)
        #         
        #         logging.info(f"✅ Existing payload dumped to local file: {validation_file_path}")
        #     except Exception as dump_error:
        #         logging.warning(f"Failed to dump existing payload to local file: {str(dump_error)}")
        
        if existing_transaction:
            # UPDATE MODE: Start with existing transaction data
            logging.info("UPDATE MODE: Updating existing transaction")
            updated_transaction = existing_transaction.copy()
            
            # Ensure core fields are correct (don't trust old transaction data)
            updated_transaction['client_name'] = config.CLIENT_NAME
            updated_transaction['file_name'] = file_name
            updated_transaction['title'] = file_name
            updated_transaction['file_id'] = file_id
            updated_transaction['file_type'] = config.FILE_TYPE
            updated_transaction['client_id'] = config.CLIENT_ID
            updated_transaction['org_id'] = config.ORG_ID
            updated_transaction['process_code'] = config.PROCESS_CODE
            updated_transaction['transaction_type'] = config.TRANSACTION_TYPE
            
            # Update file_completion_date if processing is complete
            if stamped and classified:
                updated_transaction['file_completion_date'] = current_datetime
                updated_transaction['status'] = config.STATUS_COMPLETED
            else:
                updated_transaction['file_completion_date'] = None
            
            # PRESERVE existing template_info and only update classification-specific fields
            if 'template_info' not in updated_transaction or not isinstance(updated_transaction['template_info'], dict):
                # Initialize with empty structure if missing
                updated_transaction['template_info'] = {
                    "system_identified_document_category": [],
                    "user_selected_document_category": "",
                    "original_bulkscan_pdf_url": "",
                    "extracted_split_pdf_file_url": "",
                    "stamped_split_pdf_file_url": "",
                    "output_split_files_container_name": "",
                    "stamped_documents_container_name": "",
                    "document_classification_container_name": "",
                    "split_identifiers_provided_by_user": [],
                    "classification_identifiers_provided_by_user": [],
                    "extracted_page_numbers_from_ocr": [],
                    "manually_selected_page_numbers_by_user": [],
                    "rejected_split_ranges": [],
                    "subcategory": "",
                    "user_selected_category": [],
                    "extracted_information": {}
                }
            
            # Only update classification-related fields
            if classification_data:
                # Convert category to array format with confidence scores
                predicted_category_details = classification_data.get('predicted_category_details', {})
                if predicted_category_details:
                    # Format: [{"answer": 90}, {"stipulations": 85}]
                    system_identified_categories = [
                        {cat: int(conf)} for cat, conf in predicted_category_details.items()
                    ]
                else:
                    # Fallback: single category with confidence
                    category = classification_data.get('category', '')
                    confidence = classification_data.get('confidence', 0)
                    system_identified_categories = [{category: int(confidence)}] if category else []
                
                # Update ONLY classification results - preserve all other existing metadata
                updated_transaction['template_info']['system_identified_document_category'] = system_identified_categories
                
                # Add subcategory if available
                if classification_data.get('subcategory'):
                    updated_transaction['template_info']['subcategory'] = classification_data.get('subcategory', '')
                
                # Update user_selected_category based on classification results
                if predicted_category_details:
                    updated_transaction['template_info']['user_selected_category'] = list(predicted_category_details.keys())
                elif category:
                    updated_transaction['template_info']['user_selected_category'] = [category]
            
            # Update extracted information if provided
            if extraction_data:
                logging.info(f"Updating extraction data in template_info: {extraction_data}")
                updated_transaction['template_info']['extracted_information'] = extraction_data
            
            # Update stamped_split_pdf_file_url with final_pdf_url
            if final_url:
                updated_transaction['template_info']['stamped_split_pdf_file_url'] = final_url
                logging.info(f"Updated stamped_split_pdf_file_url in template_info: {final_url}")
            
            # Update processing status flags
            updated_transaction['is_stamped'] = stamped
            updated_transaction['is_classified'] = classified
            updated_transaction['final_pdf_url'] = final_url
            updated_transaction['processing_status'] = 'completed' if (stamped and classified) else 'partial'
            updated_transaction['unified_processing_timestamp'] = current_datetime
            
            # Store full classification result
            if classification_data:
                updated_transaction['classification_result'] = classification_data
        
        else:
            # CREATE MODE: Build new transaction from scratch
            logging.info("CREATE MODE: Building new transaction")
            logging.info(f"Using file_id: {file_id}")
            logging.info(f"Config CLIENT_NAME value: '{config.CLIENT_NAME}'")
            logging.info(f"File name for title: '{file_name}'")
            
            # Convert category to array format with confidence scores
            if classification_data:
                predicted_category_details = classification_data.get('predicted_category_details', {})
                if predicted_category_details:
                    # Format: [{"answer": 90}, {"stipulations": 85}]
                    system_identified_categories = [
                        {cat: int(conf)} for cat, conf in predicted_category_details.items()
                    ]
                else:
                    # Fallback: single category with confidence
                    category = classification_data.get('category', '')
                    confidence = classification_data.get('confidence', 0)
                    system_identified_categories = [{category: int(confidence)}] if category else []
            else:
                system_identified_categories = []
            
            # Build template_info structure
            template_info = {
                "system_identified_document_category": system_identified_categories,
                "user_selected_document_category": "",
                "original_bulkscan_pdf_url": "",
                "extracted_split_pdf_file_url": source_pdf_url if source_pdf_url else "",
                "stamped_split_pdf_file_url": final_url if stamped else "",
                "output_split_files_container_name": config.STAMPED_CONTAINER,
                "stamped_documents_container_name": config.STAMPED_CONTAINER,
                "document_classification_container_name": config.CLASSIFICATION_CONTAINER,
                "split_identifiers_provided_by_user": [],
                "classification_identifiers_provided_by_user": [],
                "extracted_page_numbers_from_ocr": [],
                "manually_selected_page_numbers_by_user": [],
                "rejected_split_ranges": []
            }
            
            # Add subcategory if available
            if classification_data and classification_data.get('subcategory'):
                template_info['subcategory'] = classification_data.get('subcategory', '')
            
            # Add user_selected_category if available
            if classification_data and classification_data.get('category'):
                # Extract category names from predicted_category_details
                if predicted_category_details:
                    template_info['user_selected_category'] = list(predicted_category_details.keys())
                else:
                    template_info['user_selected_category'] = [classification_data.get('category', '')]
            
            # Add extracted information from extraction API
            if extraction_data:
                logging.info(f"Adding extraction data to template_info (CREATE mode): {extraction_data}")
                template_info['extracted_information'] = extraction_data
            else:
                logging.warning("No extraction_data available, adding empty extracted_information structure (CREATE mode)")
                template_info['extracted_information'] = {
                    "PlaintiffName": "",
                    "DefendantName": "",
                    "CaseNumber": "",
                    "FileNumber": "",
                    "Address": "",
                    "DefendantType": ""
                }
            
            # Create new transaction
            updated_transaction = {
                # Core identification fields
                'org_id': config.ORG_ID,
                'client_name': config.CLIENT_NAME,
                'client_id': config.CLIENT_ID,
                'file_id': file_id,
                'file_name': file_name,
                'file_type': config.FILE_TYPE,
                'title': file_name,  # Use original filename as title
                
                # Date fields
                'file_open_date': current_datetime,
                'file_receive_date': current_datetime,
                'file_completion_date': current_datetime if (stamped and classified) else None,
                'date_created': current_datetime,
                
                # Status fields
                # 'state': config.STATE,
                'status': config.STATUS_COMPLETED if (stamped and classified) else config.STATUS_EXCEPTION,
                'process_code': config.PROCESS_CODE,
                'transaction_type': config.TRANSACTION_TYPE,
                
                # Template info
                'template_info': template_info,
                
                # Output and metadata
                'output': final_url,
                'queue_name': config.QUEUE_NAME_WMT,
                'unified_processing_timestamp': current_datetime,
                'processing_type': 'unified_parallel',
                'is_stamped': stamped,
                'is_classified': classified,
                'final_pdf_url': final_url,
                'processing_status': 'completed' if (stamped and classified) else 'partial',
                
                # Classification result
                'classification_result': classification_data if classification_data else {}
            }
            
            # Verify the transaction dictionary was created correctly
            logging.info("Transaction dictionary created with values:")
            logging.info(f"  client_name in dict: '{updated_transaction.get('client_name')}'")
            logging.info(f"  file_name in dict: '{updated_transaction.get('file_name')}'")
            logging.info(f"  title in dict: '{updated_transaction.get('title')}'")
        
        # Prepare transaction payload
        # Both UPDATE and CREATE MODE: Send data directly at root level
        # The WMT API appears to not properly handle nested 'transaction' object
        transaction_payload = updated_transaction
        
        # Dump updated transaction to local JSON file for validation (after update)
        # try:
        #     validation_file_name = f"{file_id}_updated_payload_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.json"
        #     validation_file_path = os.path.join(os.getcwd(), validation_file_name)
        #     
        #     updated_json = json.dumps(transaction_payload, indent=2, default=str)
        #     with open(validation_file_path, 'w', encoding='utf-8') as f:
        #         f.write(updated_json)
        #     
        #     logging.info(f"✅ Updated payload dumped to local file: {validation_file_path}")
        # except Exception as dump_error:
        #     logging.warning(f"Failed to dump updated payload to local file: {str(dump_error)}")
        
        # Log the transaction update/create
        if existing_transaction:
            logging.info("Updating WMT transaction:")
            logging.info(f"  - Transaction ID: {updated_transaction.get('transation_id', 'N/A')}")
        else:
            logging.info("Creating new WMT transaction:")
        
        logging.info(f"  - File ID: {updated_transaction.get('file_id', 'N/A')}")
        logging.info(f"  - Client Name: {updated_transaction.get('client_name', 'N/A')}")
        logging.info(f"  - File Name: {updated_transaction.get('file_name', 'N/A')}")
        logging.info(f"  - Title: {updated_transaction.get('title', 'N/A')}")
        logging.info(f"  - Category: {updated_transaction['template_info'].get('system_identified_document_category', 'N/A')}")
        logging.info(f"  - Status: {updated_transaction.get('status', 'N/A')}")
        
        # Update WMT database
        headers = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}
        
        # Log payload structure for debugging
        logging.info("Sending payload to WMT API:")
        logging.info(f"  file_id: {transaction_payload.get('file_id', 'N/A')}")
        logging.info(f"  client_name: {transaction_payload.get('client_name', 'N/A')}")
        logging.info(f"  file_name: {transaction_payload.get('file_name', 'N/A')}")
        logging.info(f"  title: {transaction_payload.get('title', 'N/A')}")
        logging.info(f"  process_code: {transaction_payload.get('process_code', 'N/A')}")
        
        wmt_response = requests.post(
            config.TRANSACTION_URL,
            json=transaction_payload,
            headers=headers,
            timeout=30
        )
        
        if wmt_response.status_code in [200, 201]:
            if existing_transaction:
                logging.info("✅ WMT transaction updated successfully")
            else:
                logging.info("✅ WMT transaction created successfully")
            
            # Try to parse JSON response, but handle empty responses
            transaction_id = None
            try:
                if wmt_response.text.strip():  # Check if response has content
                    response_data = wmt_response.json()
                    if 'Transation_id' in response_data:
                        transaction_id = response_data['Transation_id']
                        logging.info(f"  - Transaction ID: {transaction_id}")
                        # Store the new transaction ID in our data
                        updated_transaction['transation_id'] = transaction_id
                else:
                    logging.info("  - API returned empty response (success with no body)")
            except Exception as json_error:
                logging.warning(f"Could not parse response JSON (this is OK if API returns empty body): {str(json_error)}")
                logging.info(f"  - Response text: '{wmt_response.text}'")
            
            # Upload updated/new transaction JSON to jsonfiles container
            try:
                blob_service_client = BlobServiceClient.from_connection_string(config.AZURE_WEB_JOBS_STORAGE)
                json_blob_name = f"{updated_transaction.get('file_id', 'unknown')}.json"
                blob_client = blob_service_client.get_blob_client(
                    container=config.METADATA_CONTAINER,
                    blob=json_blob_name
                )
                
                updated_json = json.dumps(updated_transaction, indent=2, default=str)
                blob_client.upload_blob(updated_json, overwrite=True, content_type='application/json')
                
                if existing_transaction:
                    logging.info(f"✅ Updated transaction JSON uploaded: {json_blob_name}")
                else:
                    logging.info(f"✅ New transaction JSON created: {json_blob_name}")
                
            except Exception as upload_error:
                logging.warning(f"Failed to upload transaction JSON: {str(upload_error)}")
            
            return True
        else:
            logging.error(f"❌ WMT update failed: {wmt_response.status_code}")
            logging.error(f"   Response: {wmt_response.text}")
            return False
            
    except Exception as e:
        logging.error(f'WMT database update error: {str(e)}')
        import traceback
        logging.error(f'Traceback: {traceback.format_exc()}')
        return False


@app.function_name(name="healthCheck")
@app.route(route="health", auth_level=func.AuthLevel.ANONYMOUS)
def health_check(req: func.HttpRequest) -> func.HttpResponse:
    """Simple health check"""
    return func.HttpResponse(
        json.dumps({
            "status": "healthy",
            "timestamp": datetime.utcnow().isoformat(),
            "architecture": "fixed_classification_parsing",
            "queue": config.STAMPING_QUEUE_NAME,
            "apis": {
                "stamping": bool(config.STAMPING_API_URL),
                "classification": bool(config.CLASSIFICATION_API_URL),
                "wmt": bool(config.TRANSACTION_URL)
            }
        }, indent=2),
        status_code=200,
        headers={"Content-Type": "application/json"}
    )


# Startup logging
if __name__ == "__main__":
    logging.info("=== FIXED DOCUMENT PROCESSOR INITIALIZED ===")
    logging.info("Queue: %s", config.STAMPING_QUEUE_NAME)
    logging.info("Flow: %s → [Fixed Function] → %s", config.SOURCE_CONTAINER, config.CLASSIFICATION_CONTAINER)
    logging.info("APIs: Stamping + Classification (FIXED PARSING) + WMT")
    logging.info("Health check: /api/health")