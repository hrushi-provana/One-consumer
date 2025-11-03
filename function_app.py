"""
Unified Document Processing Azure Function App
Single queue trigger for parallel stamping and classification processing.

Architecture:
- Single Queue Trigger: Processes PDFs from splittingstorage using unified processor
- Parallel Processing: Both stamping and classification run concurrently from same message
- Combined Results: Final stamped + classified PDF stored in classificationstorage
- Single WMT Update: One database update with combined results from both services
- Shared utilities for blob operations, error handling, and API notifications
"""
import logging
import json
import asyncio
from datetime import datetime
import azure.functions as func

# Import configuration and unified processor
from config import config
from unified_processor import unified_processor

# Configure logging
logging.basicConfig(level=logging.INFO)

# Create the Function App
app = func.FunctionApp()

# Log configuration on startup
config.log_configuration_summary()

# Validate configuration on startup
validation_results = config.validate_required_settings()
if not validation_results['all_valid']:
    logging.error("Configuration validation failed!")
    for setting, valid in validation_results.items():
        if not valid and setting not in ['all_valid', 'stamping_service_valid', 'classification_service_valid']:
            logging.error(f"  - {setting}: INVALID")
else:
    logging.info("Configuration validation passed ✓")


@app.function_name(name="unifiedProcessingQueueTrigger")
@app.queue_trigger(arg_name="msg", queue_name=config.STAMPING_QUEUE_NAME, connection="AzureWebJobsStorage")
def unified_processing_queue_trigger(msg: func.QueueMessage):
    """
    Single queue trigger for unified parallel processing
    Processes PDFs through both stamping and classification services in parallel
    Final results stored in classification container with single WMT update
    """
    try:
        logging.info(f'=== UNIFIED PARALLEL PROCESSING - Processing message: {msg.id} ===')
        
        # Get message content
        message_text = msg.get_body().decode('utf-8')
        logging.info(f'Unified processing queue message received: {message_text}')
        
        # Validate overall configuration
        validation = config.validate_required_settings()
        if not validation['all_valid']:
            error_msg = "System configuration is invalid for unified processing"
            logging.error(error_msg)
            logging.error("Required settings missing - cannot proceed with unified processing")
            return
        
        # Process the message using unified processor
        try:
            # Run async processing in sync context
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            
            try:
                result = loop.run_until_complete(
                    unified_processor.process_queue_message(message_text, msg.id)
                )
                
                if result.get('success'):
                    if result.get('skipped'):
                        logging.info(f"Unified processing message skipped: {result.get('reason', 'Unknown reason')}")
                    else:
                        logging.info(f"=== UNIFIED PROCESSING COMPLETED SUCCESSFULLY ===")
                        scenario = result.get('scenario', 'unknown')
                        file_id = result.get('file_id', 'unknown')
                        stamped = result.get('stamped', False)
                        classified = result.get('classified', False)
                        
                        logging.info(f"Processing scenario: {scenario}")
                        logging.info(f"File ID: {file_id}")
                        logging.info(f"Services completed - Stamped: {stamped}, Classified: {classified}")
                        
                        if result.get('final_url'):
                            logging.info(f"Final PDF URL: {result.get('final_url')}")
                        
                        if result.get('classification_data'):
                            classification_data = result.get('classification_data')
                            logging.info(f"Classification result: {classification_data.get('category', 'N/A')} "
                                       f"(Confidence: {classification_data.get('confidence', 'N/A')})")
                        
                        # Log service-specific results
                        stamping_result = result.get('stamping_result', {})
                        if stamping_result.get('success'):
                            stamped_size = stamping_result.get('stamped_size_mb', 0)
                            logging.info(f"Stamping service: SUCCESS (Output: {stamped_size:.2f} MB)")
                        
                        classification_result = result.get('classification_result', {})
                        if classification_result.get('success'):
                            logging.info(f"Classification service: SUCCESS")
                        
                        # Log WMT update result
                        wmt_result = result.get('wmt_result', {})
                        if wmt_result.get('success'):
                            logging.info(f"WMT database update: SUCCESS (Status: {wmt_result.get('status_code', 'Unknown')})")
                        else:
                            logging.warning(f"WMT database update failed: {wmt_result.get('error', 'Unknown')}")
                            
                else:
                    logging.error(f"=== UNIFIED PROCESSING FAILED ===")
                    logging.error(f"Overall error: {result.get('error', 'Unknown error')}")
                    
                    # Log failure scenario details
                    scenario = result.get('scenario', 'unknown')
                    logging.error(f"Failure scenario: {scenario}")
                    
                    file_id = result.get('file_id', 'unknown') 
                    logging.error(f"File ID: {file_id}")
                    
                    # Log individual service results
                    stamping_result = result.get('stamping_result', {})
                    classification_result = result.get('classification_result', {})
                    
                    stamping_success = stamping_result.get('success', False)
                    classification_success = classification_result.get('success', False)
                    
                    logging.error(f"Service results - Stamping: {'SUCCESS' if stamping_success else 'FAILED'}, "
                                f"Classification: {'SUCCESS' if classification_success else 'FAILED'}")
                    
                    # Log specific service errors
                    if not stamping_success:
                        stamping_error = stamping_result.get('error', 'Unknown stamping error')
                        logging.error(f"Stamping service error: {stamping_error}")
                        
                    if not classification_success:
                        classification_error = classification_result.get('error', 'Unknown classification error')
                        logging.error(f"Classification service error: {classification_error}")
                    
                    # Log cleanup results
                    wmt_result = result.get('wmt_result', {})
                    if wmt_result.get('success'):
                        logging.info("WMT database updated with exception status")
                    else:
                        logging.warning(f"WMT database update failed: {wmt_result.get('error', 'Unknown')}")
                    
                    sharepoint_result = result.get('sharepoint_result', {})
                    if sharepoint_result.get('success'):
                        logging.info("File moved to SharePoint exception folder")
                    else:
                        logging.warning(f"SharePoint move failed: {sharepoint_result.get('error', 'Unknown')}")
                    
            finally:
                loop.close()
                
        except Exception as processing_error:
            error_msg = f'Unified processor error: {str(processing_error)}'
            logging.error(error_msg)
            logging.error(f'Processing exception for message {msg.id}')
            
    except Exception as e:
        error_msg = f'Unified processing queue trigger error: {str(e)}'
        logging.error(error_msg)
        logging.error(f'Message details - ID: {msg.id}, Insertion time: {msg.insertion_time}')


@app.function_name(name="healthCheck")
@app.route(route="health", auth_level=func.AuthLevel.ANONYMOUS)
def health_check(req: func.HttpRequest) -> func.HttpResponse:
    """
    Health check endpoint for monitoring the merged function app
    Returns the status of both services and their configurations
    """
    try:
        logging.info("Health check requested")
        
        # Get configuration validation results
        validation = config.validate_required_settings()
        config_summary = config.get_config_summary()
        
        # Prepare health status for unified architecture
        health_status = {
            "status": "healthy" if validation['all_valid'] else "degraded",
            "timestamp": datetime.utcnow().isoformat(),
            "version": "2.0.0",
            "architecture": "unified_parallel_processing",
            "processing_type": "parallel_stamping_and_classification",
            "unified_service": {
                "status": "healthy" if validation['all_valid'] else "unhealthy",
                "queue": config_summary['stamping_queue'],  # Single queue for unified processing
                "source_container": config_summary['source_container'],
                "final_container": config_summary['classification_container'],
                "parallel_services": {
                    "stamping": {
                        "enabled": validation['stamping_service_valid'],
                        "api_configured": config_summary['stamping_api_configured']
                    },
                    "classification": {
                        "enabled": validation['classification_service_valid'],
                        "api_configured": config_summary['classification_api_configured'],
                        "wmt_api_configured": config_summary['wmt_api_configured']
                    }
                }
            },
            "storage": {
                "account_configured": bool(config_summary['storage_account_name']),
                "connection_configured": config_summary['storage_connection_configured'],
                "containers": {
                    "source": config_summary['source_container'],
                    "stamped": config_summary['stamped_container'], 
                    "classification": config_summary['classification_container'],
                    "results": config_summary['results_container'],
                    "metadata": config_summary['metadata_container']
                },
                "flow": "source → parallel_processing → classification_final"
            },
            "external_apis": {
                "stamping_api": config_summary['stamping_api_configured'],
                "classification_api": config_summary['classification_api_configured'],
                "exception_api": config_summary['exception_api_configured'],
                "file_share_endpoint": config_summary['file_share_endpoint_configured'],
                "wmt_api": config_summary['wmt_api_configured']
            },
            "validation_details": {
                key: value for key, value in validation.items()
                if key not in ['all_valid', 'stamping_service_valid', 'classification_service_valid']
            }
        }
        
        # Determine HTTP status code
        status_code = 200 if validation['all_valid'] else 503
        
        return func.HttpResponse(
            json.dumps(health_status, indent=2),
            status_code=status_code,
            headers={"Content-Type": "application/json"}
        )
        
    except Exception as e:
        error_response = {
            "status": "error",
            "timestamp": datetime.utcnow().isoformat(),
            "error": str(e)
        }
        
        return func.HttpResponse(
            json.dumps(error_response, indent=2),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )


@app.function_name(name="configInfo")
@app.route(route="config", auth_level=func.AuthLevel.FUNCTION)
def config_info(req: func.HttpRequest) -> func.HttpResponse:
    """
    Configuration information endpoint (requires function-level auth)
    Returns detailed configuration summary without sensitive data
    """
    try:
        logging.info("Configuration info requested")
        
        config_summary = config.get_config_summary()
        validation = config.validate_required_settings()
        
        config_info = {
            "timestamp": datetime.utcnow().isoformat(),
            "function_app": "unified-document-processor",
            "version": "2.0.0",
            "architecture": "unified_parallel_processing",
            "configuration": config_summary,
            "validation": validation,
            "processing_flow": {
                "input_queue": config_summary['stamping_queue'],
                "source_container": config_summary['source_container'],
                "parallel_services": ["stamping", "classification"],
                "final_container": config_summary['classification_container'],
                "wmt_update": "single_combined_update"
            },
            "environment": {
                "functions_runtime": config_summary['functions_runtime'],
                "appinsights_configured": config_summary['appinsights_configured']
            }
        }
        
        return func.HttpResponse(
            json.dumps(config_info, indent=2),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )
        
    except Exception as e:
        error_response = {
            "error": str(e),
            "timestamp": datetime.utcnow().isoformat()
        }
        
        return func.HttpResponse(
            json.dumps(error_response, indent=2),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )


# Startup logging
if __name__ == "__main__":
    logging.info("=== UNIFIED DOCUMENT PROCESSOR FUNCTION APP INITIALIZED ===")
    logging.info("Architecture: Unified Parallel Processing")
    logging.info("Input Queue: %s", config.STAMPING_QUEUE_NAME)
    logging.info("Processing Flow: %s → parallel(stamping + classification) → %s", 
                config.SOURCE_CONTAINER, config.CLASSIFICATION_CONTAINER)
    logging.info("Services: Unified processor with parallel stamping and classification")
    logging.info("Health check available at: /api/health")
    logging.info("Configuration info available at: /api/config")
    logging.info("================================================================")