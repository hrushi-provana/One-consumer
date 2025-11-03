# URGENT: Storage Key Update Required

## ⚠️ DEPLOYMENT ERROR: Storage Authentication Failed

**Error Message:**
```
Server failed to authenticate the request. Make sure the value of Authorization header is formed correctly including the signature.
```

**Root Cause:** 
Your storage account keys for `gurstelblobsftpqa` have expired or are invalid.

## 🔧 IMMEDIATE FIX STEPS:

### 1. Regenerate Storage Keys (Azure Portal)
1. Go to Azure Portal → Storage Accounts → `gurstelblobsftpqa`
2. Security + networking → Access keys
3. Regenerate Key 1
4. Copy the new Connection string

### 2. Update Function App Configuration
1. Go to Function App → `parallel-processor`
2. Settings → Configuration
3. Edit `AzureWebJobsStorage` setting
4. Paste new connection string
5. Save and Restart the Function App

### 3. Update Local Files
Replace the connection string in these files:
- `local.settings.json` → AzureWebJobsStorage
- `Env_var_Azure_Format.json` → AzureWebJobsStorage value
- `config.py` → Default connection string values

### 4. Redeploy
After updating the storage keys:
```bash
func azure functionapp publish parallel-processor
```

## 🔗 Connection String Format:
```
DefaultEndpointsProtocol=https;AccountName=gurstelblobsftpqa;AccountKey=[NEW_KEY];EndpointSuffix=core.windows.net
```

**Replace [NEW_KEY] with the regenerated key from Azure Portal**

## ✅ Verification:
Test the deployment after updating:
1. Storage authentication should succeed
2. Deployment pipeline should complete
3. Function app should start successfully

**This must be done immediately to fix the deployment issue!**