# Azure Kubernetes Service - Application Update Script (blob-log design)
# Rebuilds one or both container images and rolls the matching Deployments
# without touching manifests, Secrets, or the cluster itself.
#
# Default target is BOTH apps (proxy and worker). Pass -App proxy or -App worker
# to update only one.

param(
    [Parameter(Mandatory = $true)]
    [string]$ResourceGroupName,

    [Parameter(Mandatory = $true)]
    [string]$AcrName,

    [Parameter(Mandatory = $true)]
    [string]$AksClusterName,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[a-z0-9]{3,8}$')]
    [string]$NamePrefix = "dwp",

    [Parameter(Mandatory = $false)]
    [ValidateSet('proxy','worker','both')]
    [string]$App = 'both',

    [Parameter(Mandatory = $false)]
    [string]$ImageTag = "latest",

    [Parameter(Mandatory = $false)]
    [string]$K8sNamespace = 'dwp',

    [Parameter(Mandatory = $false)]
    [string]$SubscriptionId = ""
)

$ErrorActionPreference = "Stop"

$scriptDir       = Split-Path -Parent $MyInvocation.MyCommand.Definition
$repoRoot        = Split-Path -Parent (Split-Path -Parent $scriptDir)
$proxyDockerfile = Join-Path $repoRoot 'src/AzDocDBProxy_DualWrt/Dockerfile'
$workerDockerfile= Join-Path $repoRoot 'src/AzDocDBProxy_DualWrt.Worker/Dockerfile'

$proxyAppName  = "$NamePrefix-proxy"
$workerAppName = "$NamePrefix-worker"

$targets = @()
if ($App -eq 'proxy' -or $App -eq 'both') {
    $targets += [pscustomobject]@{
        AppName        = $proxyAppName
        ContainerName  = 'proxy'
        Repository     = 'dwp-proxy'
        Dockerfile     = $proxyDockerfile
        Kind           = 'statefulset'
    }
}
if ($App -eq 'worker' -or $App -eq 'both') {
    $targets += [pscustomobject]@{
        AppName        = $workerAppName
        ContainerName  = 'worker'
        Repository     = 'dwp-worker'
        Dockerfile     = $workerDockerfile
        Kind           = 'deployment'
    }
}

if ($SubscriptionId) {
    az account set --subscription $SubscriptionId | Out-Null
    if ($LASTEXITCODE -ne 0) { Write-Host "Error: failed to set subscription." -ForegroundColor Red; exit 1 }
}

if (-not (Get-Command az -ErrorAction SilentlyContinue))      { Write-Host "Error: 'az' not found on PATH." -ForegroundColor Red; exit 1 }
if (-not (Get-Command kubectl -ErrorAction SilentlyContinue)) { Write-Host "Error: 'kubectl' not found on PATH." -ForegroundColor Red; exit 1 }

Write-Host "`n=== AKS Deployment - Image Update (blob-log design) ===" -ForegroundColor Cyan
Write-Host "Resource Group : $ResourceGroupName" -ForegroundColor White
Write-Host "AKS cluster    : $AksClusterName" -ForegroundColor White
Write-Host "Namespace      : $K8sNamespace" -ForegroundColor White
Write-Host "ACR            : $AcrName" -ForegroundColor White
Write-Host "Name Prefix    : $NamePrefix" -ForegroundColor White
Write-Host "Target(s)      : $App" -ForegroundColor White
Write-Host "Image Tag      : $ImageTag" -ForegroundColor White
Write-Host ""

foreach ($t in $targets) {
    if (-not (Test-Path $t.Dockerfile)) {
        Write-Host "Error: dockerfile not found for $($t.Repository): $($t.Dockerfile)" -ForegroundColor Red
        exit 1
    }
}

# ---------------------------------------------------------------------------
# Step 1: Build any missing images in ACR (skip when tag already exists)
# ---------------------------------------------------------------------------
Write-Host "Step 1: Checking if Docker images exist in ACR..." -ForegroundColor Yellow

function Test-AcrImageExists {
    param([string]$Registry, [string]$Repository, [string]$Tag)
    $oldEAP = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $tags = az acr repository show-tags --name $Registry --repository $Repository --output json 2>$null
        if ($LASTEXITCODE -eq 0 -and $tags) {
            $parsed = $tags | ConvertFrom-Json
            return ($parsed -contains $Tag)
        }
    } catch { }
    finally { $ErrorActionPreference = $oldEAP }
    return $false
}

foreach ($t in $targets) {
    if (Test-AcrImageExists -Registry $AcrName -Repository $t.Repository -Tag $ImageTag) {
        Write-Host "Image '$($t.Repository):$ImageTag' found in ACR. Skipping build." -ForegroundColor Green
        continue
    }
    Write-Host "Image '$($t.Repository):$ImageTag' not found in ACR. Building and pushing..." -ForegroundColor Yellow
    Write-Host "Note: Warnings about packing source code and excluding .git files are normal and expected." -ForegroundColor Gray

    $ErrorActionPreference = 'Continue'
    az acr build `
        --registry $AcrName `
        --resource-group $ResourceGroupName `
        --image "$($t.Repository):$ImageTag" `
        --image "$($t.Repository):latest" `
        --file $t.Dockerfile `
        $repoRoot
    if ($LASTEXITCODE -ne 0) {
        Write-Host "`nError: Failed to build and push image $($t.Repository)" -ForegroundColor Red
        exit 1
    }
    $ErrorActionPreference = 'Stop'
    Write-Host "Image $($t.Repository):$ImageTag built and pushed successfully." -ForegroundColor Green
}

# ---------------------------------------------------------------------------
# Step 2: Wire kubectl and update each Deployment's image
# ---------------------------------------------------------------------------
Write-Host "`nStep 2: Wiring kubectl to '$AksClusterName' and updating Deployment(s)..." -ForegroundColor Yellow
az aks get-credentials --resource-group $ResourceGroupName --name $AksClusterName --overwrite-existing --only-show-errors | Out-Null
if ($LASTEXITCODE -ne 0) { Write-Host "Error: az aks get-credentials failed." -ForegroundColor Red; exit 1 }

$acrLoginServer = az acr show --name $AcrName --query 'loginServer' -o tsv
if (-not $acrLoginServer) { Write-Host "Error: unable to resolve ACR login server." -ForegroundColor Red; exit 1 }

foreach ($t in $targets) {
    $imageName = "$acrLoginServer/$($t.Repository):$ImageTag"
    Write-Host "  Updating $($t.AppName) ($($t.Kind)) -> $imageName" -ForegroundColor Cyan
    kubectl -n $K8sNamespace set image "$($t.Kind)/$($t.AppName)" "$($t.ContainerName)=$imageName"
    if ($LASTEXITCODE -ne 0) {
        Write-Host "`nError: Failed to set image on $($t.Kind) $($t.AppName)" -ForegroundColor Red
        exit 1
    }
}

# ---------------------------------------------------------------------------
# Step 3: Wait for rollout on each updated Deployment
# ---------------------------------------------------------------------------
Write-Host "`nStep 3: Waiting for rollouts to complete..." -ForegroundColor Yellow
foreach ($t in $targets) {
    kubectl -n $K8sNamespace rollout status "$($t.Kind)/$($t.AppName)" --timeout=10m
    if ($LASTEXITCODE -ne 0) {
        Write-Host "  Warning: '$($t.AppName)' new image did not become fully healthy within expected time." -ForegroundColor Yellow
        Write-Host "  Check 'kubectl -n $K8sNamespace describe $($t.Kind) $($t.AppName)' and 'kubectl -n $K8sNamespace get pods -l app=$($t.AppName)'." -ForegroundColor Yellow
    } else {
        Write-Host "  $($t.Kind) '$($t.AppName)' rollout complete." -ForegroundColor Green
    }
}

Write-Host "`n=== Update Complete ===" -ForegroundColor Cyan
foreach ($t in $targets) {
    Write-Host "  $($t.AppName): $acrLoginServer/$($t.Repository):$ImageTag" -ForegroundColor Green
}
Write-Host "  Manifests, Secrets, and cluster config remain unchanged." -ForegroundColor Green
Write-Host ""

# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------
$lbIp = kubectl -n $K8sNamespace get svc $proxyAppName -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>$null

Write-Host ""
Write-Host "===========================================" -ForegroundColor Green
Write-Host "  Application updated successfully!" -ForegroundColor Green
Write-Host "===========================================" -ForegroundColor Green
Write-Host "  AKS cluster : $AksClusterName" -ForegroundColor White
Write-Host "  Namespace   : $K8sNamespace" -ForegroundColor White
if ($lbIp) { Write-Host "  Endpoint    : ${lbIp}:27017 (TCP)" -ForegroundColor Cyan }
Write-Host "===========================================" -ForegroundColor Green
Write-Host ""
