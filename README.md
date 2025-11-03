# One-consumer
=======
# Unified Document Processor Azure Function

A unified Azure Function App that processes documents through both stamping and classification services **in parallel** from a single queue trigger. Both services run concurrently from the same message, with combined results stored together and a single WMT database update.

## Architecture Overview

```
┌─────────────────┐    ┌────────────────────────────────────┐    ┌───────────────────┐
│ Splitting       │    │ Unified Parallel Processing        │    │ Classification    │
│ Storage         │───▶│ ┌────────────┐ ┌────────────────┐ │───▶│ Storage           │
│ (splittingstorage)│    │ │ Stamping   │ │ Classification │ │    │ (classificationstorage)│
└─────────────────┘    │ │ Service    │ │ Service        │ │    └───────────────────┘
        │               │ └────────────┘ └────────────────┘ │             │
        ▼               └────────────────────────────────────┘             ▼
┌─────────────────┐                     │                           ┌───────────────────┐
│ Single Queue    │                     │                           │ Combined Results: │
│ (stampinputqueue)│◄────────────────────┼───────────────────────────│ • Stamped PDF     │
└─────────────────┘                     │                           │ • Classification  │
        │                               │                           │ • Single WMT      │
        ▼                               ▼                           │   Update          │
┌─────────────────┐              ┌─────────────────┐                └───────────────────┘
│ Unified Queue   │              │ Parallel        │
│ Trigger         │              │ Processing      │
│ - Single Entry  │              │ ┌─────────────┐ │
│ - CloudEvents   │              │ │ Async Tasks │ │
│ - PDF Parsing   │              │ │ • Stamping  │ │
└─────────────────┘              │ │ • Classification│ │
                                 │ └─────────────┘ │
                                 └─────────────────┘
```

## Unified Parallel Processing

### Key Architecture Changes
- **Single Queue Trigger**: `stampinputqueue` is the only entry point
- **Parallel Execution**: Both stamping and classification run concurrently using `asyncio.gather()`
- **Combined Results**: Final stamped + classified PDF stored in `classificationstorage`
- **Single WMT Update**: One database transaction with combined results from both services
- **Source Container**: PDFs come directly from `splittingstorage` (no intermediate storage)
  - WMT workflow integration
  - SharePoint exception handling
  - Metadata JSON management
  - Authentication with WMT API

## Key Features

### Parallel Processing
- Both services run independently with separate queue triggers
- No blocking dependencies between stamping and classification
### Unified Document Processor
- **Input**: PDF files from `splittingstorage` container via `stampinputqueue`
- **Processing**: Both stamping and classification execute in parallel from same queue message
- **Output**: Final PDF (stamped + classified) to `classificationstorage` container
- **Features**:
  - **Parallel Processing**: Stamping and classification run concurrently using `asyncio.gather()`
  - **CloudEvents v1.0**: Parse incoming queue messages
  - **Configurable Stamping**: Text, shape, and API integration
  - **ML Classification**: PDF analysis with retry logic and compression
  - **Combined Results**: Single output file with both operations applied
  - **Single WMT Update**: One database transaction with combined results
  - **Comprehensive Error Handling**: Handles partial success scenarios
  - **Metadata Management**: Complete processing history and results
  - **Authentication**: WMT API login with bearer token support
  - **SharePoint Integration**: Exception handling with file movement

## Processing Scenarios

### 1. Full Success (Both Services Complete)
- Stamped + classified PDF stored in `classificationstorage`
- Single WMT update with completion status
- Source file cleanup
- Full metadata preservation

### 2. Partial Success (One Service Fails)
- **Stamping succeeds, Classification fails**: Stamped PDF stored with exception status
- **Classification succeeds, Stamping fails**: Original PDF + classification stored with exception status
- WMT updated with exception status
- Failed files moved to SharePoint exception folder

### 3. Complete Failure (Both Services Fail)
- WMT updated with exception status
- Files moved to SharePoint exception folder
- Combined error details logged

## Key Features

### True Parallel Processing
- Single queue trigger eliminates sequential dependency
- Both services start simultaneously from the same message
- `asyncio.gather()` ensures concurrent execution
- Results combined only after both operations complete
- Significantly reduced total processing time

### Intelligent Result Handling
- **Both succeed**: Stamped + classified PDF in final container
- **Partial success**: Best available result with proper status tracking
- **Both fail**: Comprehensive error reporting and cleanup

### Enhanced Performance
- No intermediate storage requirements
- Reduced queue processing overhead
- Parallel API calls minimize wait times
- Efficient resource utilization

### Shared Infrastructure
- Common blob storage operations
- Unified configuration management
- Consistent error handling and logging
- Shared API notification system

### Advanced Error Handling
- Comprehensive exception handling for all scenarios
- SharePoint integration for failed file processing
- WMT workflow updates with detailed status tracking
- Retry mechanisms with exponential backoff
- Detailed logging and monitoring for both services

### Configuration Management
- Single unified configuration file
- Environment-specific settings support
- Configuration validation on startup
- Health check endpoint for monitoring unified service

## File Structure

```
unified-document-processor/
├── function_app.py              # Main Azure Function app with unified queue trigger
├── config.py                    # Unified configuration management
├── unified_processor.py         # Core unified parallel processing service
├── shared_utils.py             # Common utilities for both services
├── auth.py                     # Authentication helper for WMT API
├── stamping_service.py         # PDF stamping service implementation
├── classification_service.py    # PDF classification service implementation
├── requirements.txt            # Python dependencies
├── host.json                   # Function app configuration
├── local.settings.json         # Local development settings template
└── README.md                   # This documentation
```

## Environment Variables

### Storage Configuration
- `AzureWebJobsStorage`: Azure Storage connection string for queues and functions
- `SOURCE_CONTAINER`: Container for input files (default: `splittingstorage`)
- `STAMPED_CONTAINER`: Container for stamped files (default: `stampedstorage`)
- `CLASSIFICATION_CONTAINER`: Container for classified files (default: `classificationstorage`)

### Queue Configuration
- `STAMPING_QUEUE_NAME`: Single queue for unified processing (default: `stampinputqueue`)
- `CLASSIFICATION_QUEUE_NAME`: Legacy - not used in unified architecture

### Stamping Service Configuration
- `STAMPING_API_URL`: External stamping API endpoint
- `STAMPING_API_TIMEOUT`: API timeout in seconds (default: 300)
- `STAMP_SHAPE`: Stamp shape (default: `received`)
- `STAMP_LINE1`: First line of stamp text (default: `RECEIVED`)
- `STAMP_LINE2`: Second line of stamp text (default: `Gurstel Law Firm, P.C.`)

### Classification Service Configuration
- `CLASSIFICATION_API_URL`: External classification API endpoint
- `CLASSIFICATION_API_TIMEOUT`: API timeout in seconds (default: 900)
- `MAX_FILE_SIZE_MB`: File size threshold for compression (default: 25.0)
- `COMPRESSION_DPI`: DPI for PDF compression (default: 150)
- `COMPRESSION_JPEG_QUALITY`: JPEG quality for compression (default: 85)

### WMT API Configuration
- `LOGIN_URL`: WMT login API endpoint
- `LOGIN_EMAIL`: WMT login email
- `LOGIN_PASSWORD`: WMT login password
- `TRANSACTION_URL`: WMT transaction API endpoint
- `PROCESS_CODE`: Process code for WMT (default: 715)
- `ORG_ID`: Organization ID (default: 4)
- `CLIENT_ID`: Client ID (default: 714)

### Shared API Configuration
- `EXCEPTION_API_URL`: Exception handling API endpoint
- `FILE_SHARE_ENDPOINT`: SharePoint file upload API endpoint
- `EXCEPTION_API_TIMEOUT`: Exception API timeout (default: 60)

## Deployment

### Prerequisites
1. Azure Functions Core Tools v4
2. Python 3.9 or higher
3. Azure Storage Account with required containers
4. Azure Function App with Python 3.9+ runtime

### Local Development
1. Copy `local.settings.json` and update with your configuration
2. Install dependencies: `pip install -r requirements.txt`
3. Start local development: `func start`

### Azure Deployment
1. Deploy using Azure Functions Core Tools:
   ```bash
   func azure functionapp publish <function-app-name>
   ```
2. Configure environment variables in Azure portal or using ARM templates
3. Verify deployment using health check endpoint: `https://<app-name>.azurewebsites.net/api/health`

## Monitoring

### Health Check Endpoint
- **URL**: `/api/health`
- **Method**: GET
- **Auth**: Anonymous
- **Returns**: Unified service health status and configuration validation
- **New Fields**: Shows parallel processing status and unified architecture info

### Configuration Info Endpoint  
- **URL**: `/api/config`
- **Method**: GET
- **Auth**: Function level
- **Returns**: Detailed unified processing configuration (no sensitive data)
- **New Fields**: Processing flow, parallel services status, single queue configuration

### Application Insights
- Enhanced logging for parallel processing scenarios
- Custom metrics for combined success/failure rates
- Performance tracking for concurrent API calls and processing times
- Parallel execution timing and efficiency metrics

## Error Handling

### Unified Processing Errors
- **Full Success**: Both services complete, final PDF saved with combined results
- **Partial Success**: One service succeeds, best available result saved with exception status
- **Complete Failure**: Both services fail, comprehensive error reporting and cleanup
- **Timeout Handling**: Individual service timeouts handled gracefully
- **API Failures**: Detailed error logging for both stamping and classification APIs

### Exception Management
- SharePoint integration for failed file processing (categorized by service)
- WMT workflow updated with appropriate status codes and error details
- Source files cleaned up only after successful processing or moved to exception handling
- Detailed logging with service-specific error categorization

## Data Flow

1. **File Upload**: Files uploaded to `splittingstorage` trigger CloudEvents
2. **Unified Queue Processing**: Events sent to `stampinputqueue` (single entry point)
3. **Parallel Processing**: 
   - Stamping and classification services execute concurrently
   - Both services process the same source PDF from `splittingstorage`
   - `asyncio.gather()` coordinates parallel execution
4. **Result Combination**: 
   - Success: Stamped + classified PDF saved to `classificationstorage`
   - Partial: Best available result saved with appropriate status
5. **Single WMT Update**: One database transaction with combined results from both services
6. **Cleanup**: Source files deleted after successful processing

## Business Logic Preservation

The unified function maintains and enhances all original business logic:

### Enhanced from document-watermark-consumer:
- CloudEvents v1.0 parsing (preserved)
- PDF stamping with configurable parameters (preserved)
- Source metadata preservation (enhanced with parallel processing info)
- Exception API integration (enhanced with service categorization)
- Dynamic destination path creation (optimized for unified workflow)

### Enhanced from documentclassificationconsumer:
- PDF compression for large files (preserved)
- Classification API integration with retry (preserved)
- WMT authentication and workflow updates (enhanced with combined results)
- SharePoint exception handling (enhanced with service-specific categorization)
- Metadata JSON management (enhanced with parallel processing tracking)
- File cleanup after processing (enhanced with parallel success validation)

### New Unified Capabilities:
- **Parallel Service Coordination**: Both services execute concurrently
- **Combined Result Management**: Single output with both operations applied
- **Intelligent Failure Handling**: Graceful degradation with partial success scenarios
- **Enhanced Metadata**: Complete processing history and parallel execution tracking
- **Optimized Performance**: Reduced total processing time through true parallelism

## Performance Considerations

- **True Parallel Processing**: Both services execute simultaneously, not sequentially
- **Optimized Resource Usage**: Single function instance handles both operations
- **Reduced Queue Overhead**: Single queue trigger eliminates intermediate messaging
- **Enhanced Throughput**: Significantly faster total processing times
- **Intelligent Scaling**: Function scales based on single queue depth
- **Memory Efficiency**: Shared resource utilization for both services
- **Advanced Timeout Handling**: Service-specific timeouts with parallel coordination
- **Enhanced Retry Logic**: Exponential backoff for transient failures in both services
- **Optimized Memory Management**: Efficient blob streaming and cleanup for parallel operations

## Migration from Sequential Architecture

### Key Changes
- **Queue Architecture**: From two separate queues to single unified queue trigger
- **Processing Model**: From sequential (stamping → classification) to true parallel execution
- **Storage Flow**: From splittingstorage → stampedstorage → classificationstorage to splittingstorage → classificationstorage
- **WMT Updates**: From separate updates per service to single combined update
- **Error Handling**: Enhanced to handle parallel processing scenarios and partial successes

### Benefits
- **50%+ Faster Processing**: Both services run concurrently instead of sequentially
- **Simplified Architecture**: Single entry point reduces complexity
- **Improved Reliability**: Better error handling with partial success scenarios
- **Resource Optimization**: More efficient use of compute and storage resources
- **Enhanced Monitoring**: Unified health checks and performance metrics

### Backward Compatibility
- All environment variables preserved (with some additions)
- API endpoints remain the same
- Health check and config endpoints enhanced but backward compatible
- All business logic and external API integrations preserved

## Security

- Function-level authentication for configuration endpoints
- Secure credential management through Azure Key Vault integration
- Connection string encryption
- API key protection in environment variables
- Managed identity support for Azure resource access
- Enhanced audit logging for parallel processing operations

---

## Version History

**v2.0.0** - Unified Parallel Processing Architecture
- Single queue trigger for both services
- True parallel execution using asyncio
- Combined result storage and single WMT updates
- Enhanced error handling for partial success scenarios
- Optimized performance and resource utilization

**v1.0.0** - Sequential Merged Architecture  
- Two separate queue triggers
- Sequential processing (stamping → classification)
- Separate service implementations with shared utilities
