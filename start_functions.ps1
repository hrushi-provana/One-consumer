# Start Azure Functions - Simple Startup Script

Write-Host "🚀 Starting Azure Functions..." -ForegroundColor Green

# Activate virtual environment
Write-Host "📦 Activating virtual environment..." -ForegroundColor Yellow
& .\.venv\Scripts\Activate.ps1

# Check if func is available
Write-Host "🔍 Checking Azure Functions Core Tools..." -ForegroundColor Yellow
try {
    $funcVersion = func --version
    Write-Host "✅ Azure Functions Core Tools version: $funcVersion" -ForegroundColor Green
} catch {
    Write-Host "❌ Azure Functions Core Tools not found" -ForegroundColor Red
    Write-Host "Please install: npm install -g azure-functions-core-tools@4 --unsafe-perm true" -ForegroundColor Yellow
    exit 1
}

# Test Python function import
Write-Host "🐍 Testing Python function import..." -ForegroundColor Yellow
try {
    & .\.venv\Scripts\python.exe -c "import function_app; print('✅ Function app loaded successfully')"
} catch {
    Write-Host "❌ Error importing function app" -ForegroundColor Red
    exit 1
}

Write-Host "🌐 Starting Azure Functions host..." -ForegroundColor Green
Write-Host "📍 Functions will be available at: http://localhost:7071" -ForegroundColor Cyan
Write-Host "🔧 Use Ctrl+C to stop the functions host" -ForegroundColor Gray
Write-Host ""

# Start the functions host
func host start --port 7071