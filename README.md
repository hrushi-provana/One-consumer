# Document Processing Azure Function# Simplified Document Processor



Azure Function that processes PDFs through stamping, classification, and WMT database integration.A streamlined Azure Function that processes documents through both stamping and classification APIs from a single queue trigger.



## Features## ✅ Simplified Architecture



- **Stamping**: Adds "RECEIVED" watermark to PDFs```

- **Classification**: AI-powered document categorization  splittingstorage → stampinputqueue → [Single Function] → classificationstorage

- **WMT Integration**: Updates or creates transactions in WMT database                                          ↓

- **PDF Chunking**: Handles large PDFs (>25MB) automatically                                    [Direct API Calls]

- **UUID Fallback**: Generates file_id if not present in metadata                                    • Stamping API

                                    • Classification API  

## Architecture                                    • WMT Database Update

```

```

Queue (stampinputqueue) → Download PDF → Parallel Processing → Upload → WMT Update## 🚀 Key Features

                              ↓              ↓                    ↓         ↓

                        Get file_id   Stamping API      classificationstorage- **Single Queue Entry**: Only `stampinputqueue` triggers processing

                        Get existing  Classification API- **Direct API Calls**: No service wrapper classes or complex orchestration

                        transaction- **Two Containers**: Source → Final output (no intermediate storage)

```- **Parallel Processing**: Both APIs called simultaneously using `asyncio.gather()`

- **Fixed Classification Parsing**: Correctly extracts category, subcategory, and confidence

## Quick Start- **Simple WMT Integration**: Direct database updates with classification results



### Local Development## 📁 Project Structure



1. Install dependencies:```

```bashsimplified-document-processor/

pip install -r requirements.txt├── function_app.py              # Main Azure Function (single entry point)

```├── config.py                    # Essential configuration only

├── requirements.txt             # Python dependencies

2. Update `local.settings.json` with your configuration├── host.json                   # Function app configuration

├── local.settings.json         # Local development settings

3. Run locally:└── README.md                   # This documentation

```bash```

func start

```## 🔧 Configuration



### Deploy to Azure### Environment Variables



```bash#### Storage (Essential Only)

func azure functionapp publish <function-app-name>- `AzureWebJobsStorage`: Azure Storage connection string

```- `SOURCE_CONTAINER`: Input container (default: `splittingstorage`)

- `CLASSIFICATION_CONTAINER`: Output container (default: `classificationstorage`)

## Configuration

#### Queue (Single Entry Point)

Key environment variables in `local.settings.json`:- `STAMPING_QUEUE_NAME`: Processing queue (default: `stampinputqueue`)



```json#### APIs

{- `STAMPING_API_URL`: External stamping API endpoint

  "AzureWebJobsStorage": "<connection_string>",- `CLASSIFICATION_API_URL`: External classification API endpoint

  "SOURCE_CONTAINER": "splittingstorage",- `LOGIN_URL`: WMT database login endpoint

  "CLASSIFICATION_CONTAINER": "classificationstorage",- `TRANSACTION_URL`: WMT database transaction endpoint

  "METADATA_CONTAINER": "jsonfiles",

  "STAMPING_QUEUE_NAME": "stampinputqueue",## 📊 Processing Flow

  

  "STAMPING_API_URL": "https://<stamping-api>.azurewebsites.net/api/stamp",1. **Message Received**: From `stampinputqueue`

  "CLASSIFICATION_API_URL": "https://<classification-api>.azurewebsites.net/api/pdf?code=<key>",2. **PDF Downloaded**: From `splittingstorage` container

  3. **APIs Called**: Stamping + Classification in parallel

  "LOGIN_URL": "http://<wmt-server>/api/Session/login",4. **Classification Parsed**: Correctly extracts:

  "TRANSACTION_URL": "http://<wmt-server>/api/Transaction",   - Category (e.g., "Stipulations")

  "CLIENT_NAME": "Your Client Name",   - Subcategory (e.g., "Application for Stipulated Judgment...")

  "CLIENT_ID": "714",   - Confidence (e.g., 95.0 from "95/100")

  "PROCESS_CODE": "715"5. **Final PDF Uploaded**: To `classificationstorage` with metadata

}6. **Database Updated**: WMT with combined results

```

## 🎯 Benefits of Simplification

## Processing Flow

- **90% Less Code**: From 2000+ lines to ~400 lines

1. **Queue Trigger**: CloudEvent from Azure Storage blob creation- **No Intermediate Storage**: Direct source → final

2. **Metadata Check**: Gets `file_id` from blob metadata (or generates UUID)- **Single Entry Point**: One queue, one function

3. **Transaction Retrieval**: Downloads existing JSON from jsonfiles (if exists)- **Faster Processing**: No overhead from wrapper classes

4. **PDF Processing**: Parallel stamping + classification- **Easier Debugging**: All logic in one place

5. **Upload**: Saves final PDF to classificationstorage- **Correct Classification**: Fixed parsing for API response

6. **WMT Update**: Updates/creates transaction with results- **Simpler Configuration**: Only essential settings

7. **Save JSON**: Stores transaction in jsonfiles container

## 🚀 Usage

## Endpoints

### Start the Function

- `POST /api/processDocumentFixed` - Queue-triggered processing```bash

- `GET /api/health` - Health check endpointfunc start

```

## Monitoring

### Monitor Processing

### Success IndicatorsCheck logs for:

``````

✅ WMT authentication successful✅ SUCCESSFULLY EXTRACTED: Category='Stipulations', Subcategory='Application for...', Confidence=95.0

✅ WMT transaction updated/created successfullyCategory: Stipulations

✅ Transaction JSON uploadedSubcategory: Application for Stipulated Judgment and Conditional Agreement not to Record or Execute

```Confidence: 95.0

Verdict: 95/100

### Common Issues```

- **No file_id**: UUID generated automatically

- **Large PDFs**: Automatic chunking enabled### Health Check

- **WMT errors**: Check authentication and field mappings```

GET http://localhost:7071/api/health

## Project Structure```



```## 🔍 What Was Removed

One_consumer/

├── function_app.py       # Main function logic### Unnecessary Files

├── config.py            # Configuration- ❌ `stamping_service.py` - Direct API calls instead

├── requirements.txt     # Dependencies- ❌ `classification_service.py` - Direct API calls instead  

├── host.json           # Function settings- ❌ `unified_processor.py` - Unnecessary wrapper

└── local.settings.json # Environment variables- ❌ `shared_utils.py` - Over-engineered utilities

```- ❌ `auth.py` - Simple inline authentication



## Support### Unnecessary Containers

- ❌ `stampedstorage` - No intermediate stamped files needed

Contact the development team for assistance.- ❌ `resultstorage` - Results go directly to classification container  

- ❌ `jsonfiles` - Metadata stored with blob, not separate files

### Unnecessary Configuration
- ❌ Multiple queue configurations
- ❌ Legacy compatibility settings
- ❌ Complex validation methods
- ❌ Over-engineered logging utilities

The simplified version does exactly what you need: **Single queue → Call both APIs → Store result → Done!** 🎯