<#
=====================================================================================
 01_create_workspace_items.ps1
 Create the Fabric workspace and core items for the metals-trading platform using
 the Fabric CLI (`fab`). Run interactively in PowerShell AFTER `fab auth login`.

 Creates:
   - Workspace  : Metals-Dev            (assigned to your trial F64 capacity)
   - Lakehouse  : lh_metals             (SCHEMA-ENABLED: bronze + silver schemas)
   - Warehouse  : wh_metals             (gold star schema lives here later)

 Prereqs:
   uv tool install ms-fabric-cli      # or: uv tool upgrade ms-fabric-cli
   fab auth login
   fab auth status                    # confirm you are signed in

 Notes:
   - This script is idempotent-ish: it checks existence before creating.
   - Schema-enabled lakehouses are created via the items API (creationPayload),
     because `fab mkdir` does not expose the enableSchemas flag.
=====================================================================================
#>

$ErrorActionPreference = "Stop"

$WorkspaceName = "Metals-Dev"
$LakehouseName = "lh_metals"
$WarehouseName = "wh_metals"

# --- 0. Sanity: are we authenticated? ------------------------------------------------
Write-Host "Checking fab auth status..." -ForegroundColor Cyan
fab auth status

# --- 1. Find the trial capacity name -------------------------------------------------
# List capacities and pick your Fabric (Trial) capacity name, then set it below.
Write-Host "`nAvailable capacities (look for your Trial capacity):" -ForegroundColor Cyan
fab ls .capacities

# EDIT THIS: set to the capacity name printed above (e.g. "Trial-20250101...").
# Use "none" to create on shared capacity (then assign later).
$CapacityName = Read-Host "Enter the capacity name to use for $WorkspaceName"

# --- 2. Create the workspace ---------------------------------------------------------
if ((fab exists "$WorkspaceName.Workspace") -match "true") {
    Write-Host "Workspace $WorkspaceName already exists. Skipping." -ForegroundColor Yellow
} else {
    Write-Host "Creating workspace $WorkspaceName on capacity '$CapacityName'..." -ForegroundColor Green
    fab mkdir "$WorkspaceName.Workspace" -P "capacityname=$CapacityName"
}

# Resolve the workspace id (needed for the schema-enabled lakehouse API call).
$WsId = (fab get "$WorkspaceName.Workspace" -q "id") -replace '"', ''
Write-Host "Workspace id: $WsId"

# --- 3. Create the SCHEMA-ENABLED lakehouse (bronze / silver) ------------------------
if ((fab exists "$WorkspaceName.Workspace/$LakehouseName.Lakehouse") -match "true") {
    Write-Host "Lakehouse $LakehouseName already exists. Skipping." -ForegroundColor Yellow
} else {
    Write-Host "Creating schema-enabled lakehouse $LakehouseName..." -ForegroundColor Green
    $body = @{
        displayName     = $LakehouseName
        type            = "Lakehouse"
        creationPayload = @{ enableSchemas = $true }
    } | ConvertTo-Json -Depth 5 -Compress
    # Write to a temp file to avoid PowerShell quoting issues with -i inline JSON.
    $tmp = New-TemporaryFile
    Set-Content -Path $tmp -Value $body -Encoding utf8
    fab api -X post "workspaces/$WsId/items" -i "$tmp"
    Remove-Item $tmp -Force
}

# --- 4. Create the warehouse ---------------------------------------------------------
if ((fab exists "$WorkspaceName.Workspace/$WarehouseName.Warehouse") -match "true") {
    Write-Host "Warehouse $WarehouseName already exists. Skipping." -ForegroundColor Yellow
} else {
    Write-Host "Creating warehouse $WarehouseName..." -ForegroundColor Green
    fab mkdir "$WorkspaceName.Workspace/$WarehouseName.Warehouse"
}

# --- 5. Show what we created ---------------------------------------------------------
Write-Host "`nItems in ${WorkspaceName}:" -ForegroundColor Cyan
fab ls "$WorkspaceName.Workspace" -l

Write-Host "`nDone. Bronze/silver schemas are created inside lh_metals during ingestion (guides 03-05)." -ForegroundColor Green
