# Azure Kubernetes Service Deployment Script (blob-log design)
# Deploys AzDocDBProxy_DualWrt as two Kubernetes workloads on AKS:
#   * <NamePrefix>-proxy  : MongoDB-wire TCP proxy (Service type=LoadBalancer :27017)
#   * <NamePrefix>-worker : blob-log drainer + secondary DocumentDB applier
#
# Flow:
#   Step 1: bicep pass (AKS + ACR + UAMI + Storage + LAW + workload identity).
#   Step 2: az acr build for both container images (skips when tag exists).
#   Step 3: prompt for secondary DocumentDB connection string (SecureString).
#   Step 4: substitute placeholders in k8s/dwp.yaml.tmpl and kubectl apply.
#   Step 5: wait for rollout (proxy=StatefulSet, worker=Deployment), print LB endpoint.
#
# No Key Vault. Single user-assigned MI shared by both apps via AKS Workload
# Identity (federated credential -> serviceaccount).

param(
    [Parameter(Mandatory = $true)]
    [string]$ResourceGroupName,

    [Parameter(Mandatory = $true)]
    [string]$Location,

    [Parameter(Mandatory = $true)]
    [string]$OwnerTag,

    [Parameter(Mandatory = $true)]
    [string]$PrimaryFqdn,

    [Parameter(Mandatory = $false)]
    [string]$PrimaryTlsSni = "",

    # ---- Switchover staging (migration Step 3) ---------------------------
    # -StageSwitchover:
    #   Prepare the running fleet for an in-place Step 3 flip without cutting over
    #   now. The primary stays the source and dual writes stay OFF, but the proxy
    #   pre-builds the (gated) mirror sink (BlobMirror__StageForSwitchover=true) so
    #   the flip can turn dual writes on in place — no pod restart. It also prompts
    #   for the secondary (reverse-mirror) connection string so both sides of the
    #   flip are staged in the same deploy. The flip itself is triggered later with
    #   trigger-switchover.ps1 (which hot-edits Backends:PrimaryWrite via the runtime
    #   ConfigMap). Implies mirror off + worker 0 until the flip.
    [Parameter(Mandatory = $false)]
    [switch]$StageSwitchover,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[a-z0-9]{3,8}$')]
    [string]$NamePrefix = "dwp",

    [Parameter(Mandatory = $false)]
    [string]$ImageTag = (Get-Date -Format 'yyyyMMdd-HHmmss'),

    [Parameter(Mandatory = $false)]
    [string]$SubscriptionId = "",

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 10)]
    [int]$ProxyReplicas = 2,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 10)]
    [int]$WorkerReplicas = 2,

    [Parameter(Mandatory = $false)]
    [string]$ProxyCpu = "2",

    [Parameter(Mandatory = $false)]
    [string]$ProxyMemory = "4Gi",

    [Parameter(Mandatory = $false)]
    [string]$WorkerCpu = "2",

    # Optional CPU request override. Empty = auto: min($WorkerCpu, nodeVcpu-1), which
    # leaves 1 vCPU per node for daemonsets/kubelet so the pod actually schedules on
    # a full-sized VM. Set explicitly to override (e.g. below $WorkerCpu for tighter
    # scheduling, or equal to $WorkerCpu when node has plenty of headroom).
    [Parameter(Mandatory = $false)]
    [string]$WorkerCpuRequest = "",

    [Parameter(Mandatory = $false)]
    [string]$WorkerMemory = "4Gi",

    # -1 = auto: ceil(ProxyReplicas * BlobMirrorLaneCount / WorkerReplicas), floored at 1.
    # Lease unit is a lane (R{Rid}/L{lane}) not a replica folder, so total lease units =
    # P × L. Auto-calc spreads them evenly so every worker holds at least one lane.
    # 0 = unlimited (greedy: one worker leases every lane it can). Set an explicit value to override.
    [Parameter(Mandatory = $false)]
    [ValidateRange(-1, 1024)]
    [int]$WorkerMaxLeasesPerDrainer = -1,

    # Lane count on both the writer (proxy) and reader (worker) sides. Must match the app
    # default in BlobMirrorOptions.LaneCount (currently 32). Only surface this if you know
    # you need to change it — increasing lanes multiplies the number of lease units and
    # can push scans on very small containers past the useful sharding sweet spot.
    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 256)]
    [int]$BlobMirrorLaneCount = 32,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 5000)]
    [int]$WorkerMaxBulkBatchSize = 1500,

    # ---- Collator (PLAN.md Phase 1) --------------------------------------
    # When enabled, wraps the applier so per-(db,coll) envelopes coalesce into
    # wide bulks. Defaults tuned for tail-mirror (short flush interval), NOT the
    # options defaults (120000 ms), which would add minutes of lag.
    [Parameter(Mandatory = $false)]
    [bool]$EnableCollator = $true,

    [Parameter(Mandatory = $false)]
    [ValidateRange(100, 300000)]
    [int]$CollatorFlushIntervalMs = 1500,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 100000)]
    [int]$CollatorFlushMaxDocs = 15000,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 64)]
    [int]$CollatorMaxParallelCollections = 8,

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 5000)]
    [int]$CollatorMaxBulkBatchSize = 1500,

    # Per-collection bulk-write concurrency. Envelopes are sharded by SessionId
    # (== hash(_id) mod K) so same-_id ordering is preserved. Since 2026-07-08 the
    # applier shards every flush when this value > 1 (previously only when total > chunkSize),
    # so this now directly sets steady-state MongoDB bulk concurrency per (collection, pod).
    # Combined per-collection across the fleet: value × active workers holding that
    # collection's lanes. Safe upper bound = MongoClient maxPoolSize (default 100).
    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 64)]
    [int]$CollatorMaxBulkParallelismPerCollection = 8,

    # ---- Mirror-log maintenance ------------------------------------------
    # When set, drop and recreate the mirror blob container BEFORE applying
    # the k8s manifests. Quiesces the existing fleet first (scale to 0) so
    # workers release their blob leases cleanly, then deletes the container
    # (~O(1) vs O(N) delete-batch on millions of blobs), waits for Azure's
    # ~30-60s container-name-lock to lift, recreates the empty container, and
    # lets the normal apply step scale the fleet back up. RBAC assignments
    # live at the storage-account scope, so recreating the container preserves
    # them. Use this for a clean-slate perf run when you no longer care about
    # replaying the accumulated backlog on the secondary.
    [Parameter(Mandatory = $false)]
    [switch]$PurgeMirrorContainer,

    # ---- Dual-write control ----------------------------------------------
    # -DisableDualWrites:
    #   Deploy the proxy as a PURE PASS-THROUGH: the mirror pipeline is turned
    #   off (BlobMirror__Enabled=false) so the proxy writes NOTHING to the blob
    #   log, and the worker is deployed with 0 replicas so nothing drains/applies
    #   to a secondary. Use this for the "no dual writes" migration phases
    #   (Step 1 — insert the proxy in front of the source with no replication).
    #   No secondary connection string is required in this mode — UNLESS you also
    #   pass -StageSwitchover to prepare a Step 3 flip, in which case the secondary
    #   (reverse-mirror) connection string is still captured so the later in-place
    #   flip can activate it without another deploy.
    [Parameter(Mandatory = $false)]
    [switch]$DisableDualWrites,

    # ---- AKS sizing ------------------------------------------------------
    [Parameter(Mandatory = $false)]
    [ValidateSet('Free','Standard')]
    [string]$AksSkuTier = 'Free',

    [Parameter(Mandatory = $false)]
    [string]$SystemNodeVmSize = 'Standard_D2s_v5',

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 5)]
    [int]$SystemNodeCount = 2,

    [Parameter(Mandatory = $false)]
    [string]$WorkloadNodeVmSize = 'Standard_D4s_v5',

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 20)]
    [int]$WorkloadNodeCount = 3,

    # ---- Networking / ingress --------------------------------------------
    #
    # -PrivateCluster:
    #   When set, the AKS API server is private (no public API endpoint).
    #   kubectl must run from inside the VNet or via `az aks command invoke`.
    #
    # -InternalIngress:
    #   When set, the proxy Service uses an internal Azure Standard LB
    #   (VNet-only). When absent, a public Standard LB fronts the pods.
    #   TCP idle timeout (60 min), TCP reset, and TCP health probe are set
    #   via Service annotations either way.
    [Parameter(Mandatory = $false)]
    [switch]$PrivateCluster,

    [Parameter(Mandatory = $false)]
    [switch]$InternalIngress,

    [Parameter(Mandatory = $false)]
    [string]$K8sNamespace = 'dwp',

    [Parameter(Mandatory = $false)]
    [string]$ServiceAccountName = 'dwp-sa'
)

$ErrorActionPreference = "Stop"

$scriptDir       = Split-Path -Parent $MyInvocation.MyCommand.Definition
$repoRoot        = Split-Path -Parent (Split-Path -Parent $scriptDir)
$bicepFile       = Join-Path $scriptDir 'aks_main.bicep'
$templateFile    = Join-Path $scriptDir 'k8s/dwp.yaml.tmpl'
$proxyDockerfile = Join-Path $repoRoot 'src/AzDocDBProxy_DualWrt/Dockerfile'
$workerDockerfile= Join-Path $repoRoot 'src/AzDocDBProxy_DualWrt.Worker/Dockerfile'

foreach ($p in @($bicepFile, $templateFile, $proxyDockerfile, $workerDockerfile)) {
    if (-not (Test-Path $p)) { Write-Host "Error: required path not found: $p" -ForegroundColor Red; exit 1 }
}

if (-not (Get-Command az -ErrorAction SilentlyContinue)) {
    Write-Host "Error: 'az' not found on PATH." -ForegroundColor Red; exit 1
}
if (-not (Get-Command kubectl -ErrorAction SilentlyContinue)) {
    Write-Host "Error: 'kubectl' not found on PATH." -ForegroundColor Red; exit 1
}

if ($SubscriptionId) {
    az account set --subscription $SubscriptionId | Out-Null
    if ($LASTEXITCODE -ne 0) { Write-Host "Error: failed to set subscription." -ForegroundColor Red; exit 1 }
}

az extension add --name aks-preview --only-show-errors --upgrade 2>&1 | Out-Null

$proxyAppName        = "$NamePrefix-proxy"
$workerAppName       = "$NamePrefix-worker"
$secondarySecretName = 'secondary-docdb-connstr'

# -DisableDualWrites: run the proxy as a pure pass-through. Turn the mirror
# pipeline off on the proxy (no blob writes) and force the worker to 0 replicas
# (nothing drains/applies). No secondary connection string is needed.
# -StageSwitchover: same OFF state, but pre-build the (gated) mirror sink on the
# proxy so the Step 3 flip can turn dual writes on in place — no pod restart.
# NOTE: $WorkerReplicas has [ValidateRange(1,10)] which fires on any assignment,
# so we render from a separate variable rather than reassigning it to 0.
$mirrorEnabled        = 'true'
$renderWorkerReplicas = $WorkerReplicas
$renderStageSwitchover = 'false'
if ($DisableDualWrites -or $StageSwitchover) {
    $mirrorEnabled        = 'false'
    $renderWorkerReplicas = 0
    Write-Host "Dual writes OFF: proxy forwards only (BlobMirror off) and the worker is deployed with 0 replicas." -ForegroundColor Yellow
}
if ($StageSwitchover) {
    $renderStageSwitchover = 'true'
    Write-Host "Switchover STAGED: mirror sink pre-built but gated — trigger the flip in place later with trigger-switchover.ps1." -ForegroundColor Yellow
}

if ([string]::IsNullOrWhiteSpace($PrimaryTlsSni)) {
    $PrimaryTlsSni = $PrimaryFqdn -replace '\.global\.', '.'
}

# WorkerCpuRequest auto-calc when unset: leave 1 vCPU per node for daemonsets/kubelet
# so the worker fits alongside DS pods on the workload node. Never request more than
# the limit ($WorkerCpu). SKU parse targets Standard_D<N>[a]s_v<x>; unknown SKUs fall
# back to request == limit (legacy behavior).
$workerCpuRequestAuto = $false
if ([string]::IsNullOrWhiteSpace($WorkerCpuRequest)) {
    $nodeVcpu = 0
    if ($WorkloadNodeVmSize -match '^Standard_[A-Z]+(\d+)') { $nodeVcpu = [int]$Matches[1] }
    $workerCpuLimitInt = 0
    [void][int]::TryParse($WorkerCpu, [ref]$workerCpuLimitInt)
    if ($nodeVcpu -gt 0 -and $workerCpuLimitInt -gt 0) {
        $WorkerCpuRequest = "$([Math]::Min($workerCpuLimitInt, [Math]::Max(1, $nodeVcpu - 1)))"
        $workerCpuRequestAuto = $true
    } else {
        $WorkerCpuRequest = $WorkerCpu  # fallback: request == limit
    }
}

# WorkerMaxLeasesPerDrainer auto-calc: cover P·L lease units with W workers.
#   MLPD = max(1, ceil(P * L / W))
# Lease unit is a lane (R{Rid}/L{lane}), so total lease units = P·L. Auto spreads them
# so every worker holds at least one lane; concentrate by setting a larger value or set
# 0 for greedy (one worker takes them all).
$mlpdAuto = $false
$totalLeaseUnits = $ProxyReplicas * $BlobMirrorLaneCount
if ($WorkerMaxLeasesPerDrainer -lt 0) {
    $WorkerMaxLeasesPerDrainer = [Math]::Max(1, [int][Math]::Ceiling($totalLeaseUnits / [double]$WorkerReplicas))
    $mlpdAuto = $true
}

Write-Host "`n=== Azure Kubernetes Service Deployment (blob-log design) ===" -ForegroundColor Cyan
Write-Host "Resource Group : $ResourceGroupName" -ForegroundColor White
Write-Host "Location       : $Location" -ForegroundColor White
Write-Host "Name Prefix    : $NamePrefix" -ForegroundColor White
Write-Host "Image Tag      : $ImageTag" -ForegroundColor White
Write-Host "Primary FQDN   : $PrimaryFqdn" -ForegroundColor White
if ($StageSwitchover) {
    Write-Host "Switchover     : STAGED (sink pre-built, gated — trigger the flip in place later)" -ForegroundColor Yellow
} else {
    Write-Host "Switchover     : not staged" -ForegroundColor DarkGray
}
Write-Host "Proxy tier     : $ProxyReplicas x $ProxyCpu vCPU / $ProxyMemory" -ForegroundColor White
$workerReqLabel = if ($workerCpuRequestAuto) { "req=$WorkerCpuRequest auto" } else { "req=$WorkerCpuRequest" }
Write-Host "Worker tier    : $WorkerReplicas x $WorkerCpu vCPU ($workerReqLabel) / $WorkerMemory" -ForegroundColor White
$mlpdLabel = if ($mlpdAuto) { "$WorkerMaxLeasesPerDrainer (auto: ceil($ProxyReplicas*$BlobMirrorLaneCount/$WorkerReplicas) = ceil($totalLeaseUnits/$WorkerReplicas))" } else { "$WorkerMaxLeasesPerDrainer" }
Write-Host "Blob leases    : $totalLeaseUnits total (P=$ProxyReplicas x L=$BlobMirrorLaneCount) MaxLeasesPerDrainer=$mlpdLabel" -ForegroundColor White
Write-Host "Worker bulk    : MaxBulkBatchSize=$WorkerMaxBulkBatchSize" -ForegroundColor White
if ($EnableCollator) {
    Write-Host "Collator       : ENABLED (Flush=${CollatorFlushIntervalMs}ms / ${CollatorFlushMaxDocs} docs, MaxParallelColls=$CollatorMaxParallelCollections, PerCollParallelism=$CollatorMaxBulkParallelismPerCollection, BulkBatch=$CollatorMaxBulkBatchSize)" -ForegroundColor Green
} else {
    Write-Host "Collator       : disabled (per-blob-immediate-bulk apply path)" -ForegroundColor DarkGray
}
if ($PurgeMirrorContainer) {
    Write-Host "Mirror log     : PURGE requested (fleet -> 0, drop+recreate container, fleet -> back up)" -ForegroundColor Yellow
}
if ($totalLeaseUnits -lt $WorkerReplicas) {
    $standby = $WorkerReplicas - $totalLeaseUnits
    Write-Host "  i Fleet layout: only $totalLeaseUnits lease units exist for $WorkerReplicas workers -> $standby standby worker(s). Bump ProxyReplicas or BlobMirrorLaneCount to activate them." -ForegroundColor DarkGray
}
Write-Host "AKS SKU tier   : $AksSkuTier" -ForegroundColor White
Write-Host "System pool    : $SystemNodeCount x $SystemNodeVmSize" -ForegroundColor White
Write-Host "Workload pool  : $WorkloadNodeCount x $WorkloadNodeVmSize" -ForegroundColor White
if ($PrivateCluster)  { Write-Host "API server     : PRIVATE (kubectl needs VNet reachability)" -ForegroundColor Yellow }
                 else { Write-Host "API server     : public" -ForegroundColor White }
if ($InternalIngress) { Write-Host "Ingress        : INTERNAL Azure LB (VNet-only)" -ForegroundColor Yellow }
                 else { Write-Host "Ingress        : public Azure Standard LB (60 min idle + TCP reset + TCP probe)" -ForegroundColor White }
Write-Host ""

# Create resource group if missing.
$rgId = az group show --name $ResourceGroupName --query 'id' -o tsv 2>$null
if (-not $rgId) {
    Write-Host "Creating resource group '$ResourceGroupName' in $Location ..." -ForegroundColor Yellow
    az group create --name $ResourceGroupName --location $Location `
        --tags "owner=$OwnerTag" "project=AzDocDBProxy_DualWrt" "managedBy=deploy-to-aks.ps1" | Out-Null
}

# Guard against unintended pool shrink on re-run. Bicep is authoritative on node count,
# so a re-deploy would scale an existing workload pool DOWN to $WorkloadNodeCount if
# the caller left it at the default while the cluster had been manually scaled up.
# Only auto-bump when the caller did NOT pass -WorkloadNodeCount (i.e. used the default);
# an explicit value always wins so operators can intentionally shrink.
if (-not $PSBoundParameters.ContainsKey('WorkloadNodeCount')) {
    $aksExists = az aks show -g $ResourceGroupName -n "$NamePrefix-aks" --query 'name' -o tsv 2>$null
    if ($aksExists) {
        $currentPoolCount = az aks nodepool show -g $ResourceGroupName --cluster-name "$NamePrefix-aks" --name workload --query 'count' -o tsv 2>$null
        if ($currentPoolCount -and [int]$currentPoolCount -gt $WorkloadNodeCount) {
            Write-Host "Note: workload pool currently has $currentPoolCount nodes (> default $WorkloadNodeCount); preserving current count to avoid an unintended shrink." -ForegroundColor Yellow
            Write-Host "      Pass -WorkloadNodeCount explicitly to override." -ForegroundColor DarkGray
            $WorkloadNodeCount = [int]$currentPoolCount
        }
    }
}


# ---------------------------------------------------------------------------
# Step 1: Deploy infra (AKS, ACR, UAMI, Storage, LAW, workload identity fed cred)
# ---------------------------------------------------------------------------
Write-Host "Step 1: Deploying infrastructure (AKS cluster, ACR, Managed Identity, Storage)..." -ForegroundColor Yellow
Write-Host "Note: AKS creation takes 5-10 minutes." -ForegroundColor Gray

$infraParams = @(
    "deployment", "group", "create",
    "--resource-group", $ResourceGroupName,
    "--template-file", $bicepFile,
    "--parameters",
        "location=$Location",
        "ownerTag=$OwnerTag",
        "namePrefix=$NamePrefix",
        "aksSkuTier=$AksSkuTier",
        "systemNodeVmSize=$SystemNodeVmSize",
        "systemNodeCount=$SystemNodeCount",
        "workloadNodeVmSize=$WorkloadNodeVmSize",
        "workloadNodeCount=$WorkloadNodeCount",
        "privateCluster=$($PrivateCluster.IsPresent.ToString().ToLower())",
        "internalIngress=$($InternalIngress.IsPresent.ToString().ToLower())",
        "k8sNamespace=$K8sNamespace",
        "serviceAccountName=$ServiceAccountName"
)

Write-Host "Running: az deployment group create..." -ForegroundColor Gray
$deployResultJson = az @infraParams --output json
if ($LASTEXITCODE -ne 0) {
    Write-Host "`nError: Infrastructure deployment failed" -ForegroundColor Red
    exit 1
}
Write-Host "Infrastructure deployment completed successfully" -ForegroundColor Green

$deployResult      = $deployResultJson | ConvertFrom-Json
$outputs           = $deployResult.properties.outputs
$acrName           = $outputs.acrName.value
$acrLoginServer    = $outputs.acrLoginServer.value
$sharedMiClientId  = $outputs.sharedManagedIdentityClientId.value
$storageAccountNm  = $outputs.storageAccountName.value
$mirrorContainerNm = $outputs.mirrorContainerName.value
$aksClusterName    = $outputs.aksClusterName.value

Write-Host "  AKS cluster       : $aksClusterName" -ForegroundColor Gray
Write-Host "  ACR login server  : $acrLoginServer" -ForegroundColor Gray
Write-Host "  Shared MI clientId: $sharedMiClientId" -ForegroundColor Gray
Write-Host "  Storage account   : $storageAccountNm" -ForegroundColor Gray

# ---------------------------------------------------------------------------
# Step 2: Build container images in ACR (skip if tag already exists)
# ---------------------------------------------------------------------------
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

function Invoke-AcrBuild {
    param([string]$Registry, [string]$Repository, [string]$Tag, [string]$Dockerfile, [string]$Context)
    if (Test-AcrImageExists -Registry $Registry -Repository $Repository -Tag $Tag) {
        Write-Host "Image '${Repository}:${Tag}' found in ACR. Skipping build." -ForegroundColor Green
        return
    }
    Write-Host "Image '${Repository}:${Tag}' not found in ACR. Building and pushing..." -ForegroundColor Yellow
    Write-Host "Note: Warnings about packing source code and excluding .git files are normal and expected." -ForegroundColor Gray
    az acr build --registry $Registry --resource-group $ResourceGroupName `
        --image "${Repository}:${Tag}" --image "${Repository}:latest" `
        --file $Dockerfile $Context
    if ($LASTEXITCODE -ne 0) { Write-Host "Error: failed to build $Repository." -ForegroundColor Red; exit 1 }
    Write-Host "Image ${Repository}:${Tag} built and pushed successfully." -ForegroundColor Green
}

Write-Host "`nStep 2: Checking if Docker images exist in ACR..." -ForegroundColor Yellow
Invoke-AcrBuild -Registry $acrName -Repository 'dwp-proxy'  -Tag $ImageTag -Dockerfile $proxyDockerfile  -Context $repoRoot
Invoke-AcrBuild -Registry $acrName -Repository 'dwp-worker' -Tag $ImageTag -Dockerfile $workerDockerfile -Context $repoRoot

# ---------------------------------------------------------------------------
# Step 3: Prompt for secondary DocumentDB connection string
# ---------------------------------------------------------------------------
if ($DisableDualWrites -and -not $StageSwitchover) {
    Write-Host "`nStep 3: Skipped — dual writes are disabled, so no secondary connection string is needed." -ForegroundColor Yellow
    # Placeholder value satisfies the Secret/YAML; the worker is at 0 replicas so it is never read.
    $connString = 'mongodb://disabled.invalid:27017/?dualWrites=off'
} else {
    if ($StageSwitchover) {
        # Staging a switchover: dual writes stay OFF now (mirror pipeline off, worker at 0),
        # but we capture the secondary (reverse-mirror) connection string so the later flip
        # can activate it in place without another deploy.
        Write-Host "`nStep 3: Staging switchover — dual writes stay OFF, but storing the secondary (reverse-mirror) connection string for the later flip..." -ForegroundColor Yellow
    } else {
        Write-Host "`nStep 3: Prompting for secondary DocumentDB connection string..." -ForegroundColor Yellow
    }
    $secureConnString = Read-Host -Prompt "The secondary (replication target) Azure DocumentDB connection string. Stored as a k8s Secret in the '$K8sNamespace' namespace. Enter the connection string" -AsSecureString

    $isWindowsPlatform = ($env:OS -eq 'Windows_NT') -or ((Get-Variable IsWindows -ErrorAction SilentlyContinue) -and $IsWindows)
    if ($isWindowsPlatform) {
        $connString = [Runtime.InteropServices.Marshal]::PtrToStringAuto(
            [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secureConnString)
        )
    } else {
        $bstr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secureConnString)
        try {
            $connString = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($bstr)
        } finally {
            [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
        }
    }
}

# ---------------------------------------------------------------------------
# Step 4: kubeconfig + kubectl apply
# ---------------------------------------------------------------------------
Write-Host "`nStep 4: Wiring kubectl to '$aksClusterName' and applying manifests..." -ForegroundColor Yellow
az aks get-credentials --resource-group $ResourceGroupName --name $aksClusterName --overwrite-existing --only-show-errors | Out-Null
if ($LASTEXITCODE -ne 0) { Write-Host "Error: az aks get-credentials failed." -ForegroundColor Red; exit 1 }

# If the operator did not supply a connection string, reuse the existing k8s
# Secret (avoids clobbering it on re-deploys).
if ([string]::IsNullOrWhiteSpace($connString)) {
    $nsExists = kubectl get namespace $K8sNamespace --ignore-not-found -o name 2>$null
    if (-not $nsExists) {
        Write-Host "`nError: no connection string was supplied and namespace '$K8sNamespace' does not yet exist." -ForegroundColor Red
        Write-Host "       Re-run this script and provide the secondary DocumentDB connection string." -ForegroundColor Yellow
        exit 1
    }
    $existingB64 = kubectl -n $K8sNamespace get secret $secondarySecretName -o jsonpath='{.data.connectionString}' 2>$null
    if ([string]::IsNullOrWhiteSpace($existingB64)) {
        Write-Host "`nError: unable to fetch existing k8s Secret '$secondarySecretName' in '$K8sNamespace'." -ForegroundColor Red
        exit 1
    }
    $connString = [System.Text.Encoding]::UTF8.GetString([System.Convert]::FromBase64String($existingB64))
    Write-Host "Reusing existing k8s Secret value." -ForegroundColor Green
}

# ---------------------------------------------------------------------------
# Optional: purge (drop + recreate) the mirror blob container.
# Happens after kubeconfig is wired (so we can scale the fleet) and before
# the manifest apply (so the scale-back-up happens in the normal apply step).
# ---------------------------------------------------------------------------
if ($PurgeMirrorContainer) {
    Write-Host "`nPurging mirror blob container '$mirrorContainerNm' on account '$storageAccountNm'..." -ForegroundColor Yellow

    # 1. Quiesce fleet if it exists so workers release blob leases and no new
    #    envelopes are appended while we're recreating the container.
    $proxyExists  = kubectl -n $K8sNamespace get statefulset $proxyAppName  -o name --ignore-not-found 2>$null
    $workerExists = kubectl -n $K8sNamespace get deployment  $workerAppName -o name --ignore-not-found 2>$null
    if ($proxyExists -or $workerExists) {
        Write-Host "  Scaling worker + proxy to 0 to release blob leases..." -ForegroundColor Gray
        if ($workerExists) { kubectl -n $K8sNamespace scale deployment  $workerAppName --replicas=0 | Out-Null }
        if ($proxyExists)  { kubectl -n $K8sNamespace scale statefulset $proxyAppName  --replicas=0 | Out-Null }
        if ($workerExists) { kubectl -n $K8sNamespace rollout status deployment/$workerAppName  --timeout=3m | Out-Null }
        if ($proxyExists)  { kubectl -n $K8sNamespace rollout status statefulset/$proxyAppName --timeout=3m | Out-Null }
    } else {
        Write-Host "  No existing workloads to quiesce (fresh deploy)." -ForegroundColor Gray
    }

    # 2. Delete the container. This is O(1) on the service side and reclaims
    #    every blob in one call vs an O(N) delete-batch that can take an hour
    #    on ~1M blobs. Storage-account-scoped MI role assignments survive.
    Write-Host "  Deleting container..." -ForegroundColor Gray
    az storage container delete --account-name $storageAccountNm --name $mirrorContainerNm --auth-mode login -o none 2>$null | Out-Null

    # 3. Poll for the name to free (Azure holds it for ~30-60s post-delete)
    #    and recreate. Verify via 'show' - 'create' can silently return
    #    created=false during the lock window without producing the container.
    Write-Host "  Waiting for container name to free and recreating..." -ForegroundColor Gray
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $recreated = $false
    while ($sw.Elapsed.TotalSeconds -lt 300 -and -not $recreated) {
        Start-Sleep -Seconds 10
        az storage container create --account-name $storageAccountNm --name $mirrorContainerNm --auth-mode login -o none 2>$null | Out-Null
        az storage container show   --account-name $storageAccountNm --name $mirrorContainerNm --auth-mode login -o none 2>$null | Out-Null
        if ($LASTEXITCODE -eq 0) { $recreated = $true }
    }
    if (-not $recreated) {
        Write-Host "Error: mirror container did not become available within 5 min. Re-run without -PurgeMirrorContainer once the name frees." -ForegroundColor Red
        exit 1
    }
    Write-Host "  Container '$mirrorContainerNm' is empty and ready ($([int]$sw.Elapsed.TotalSeconds)s)." -ForegroundColor Green
}

# Substitute placeholders and render to a temp manifest file.
$manifestTemp = Join-Path ([System.IO.Path]::GetTempPath()) ("dwp-manifest-$([Guid]::NewGuid().ToString('N')).yaml")

$lbInternal = if ($InternalIngress) { 'true' } else { 'false' }
$rendered = Get-Content -Raw -Path $templateFile
$replacements = [ordered]@{
    '__K8S_NAMESPACE__'          = $K8sNamespace
    '__SERVICE_ACCOUNT_NAME__'   = $ServiceAccountName
    '__SHARED_MI_CLIENT_ID__'    = $sharedMiClientId
    '__PROXY_APP_NAME__'         = $proxyAppName
    '__WORKER_APP_NAME__'        = $workerAppName
    '__SECONDARY_SECRET_NAME__'  = $secondarySecretName
    '__ACR_LOGIN_SERVER__'       = $acrLoginServer
    '__IMAGE_TAG__'              = $ImageTag
    '__STORAGE_ACCOUNT_NAME__'   = $storageAccountNm
    '__MIRROR_CONTAINER_NAME__'  = $mirrorContainerNm
    '__PRIMARY_FQDN__'           = $PrimaryFqdn
    '__PRIMARY_TLS_SNI__'        = $PrimaryTlsSni
    '__STAGE_SWITCHOVER__'       = $renderStageSwitchover
    '__PROXY_REPLICAS__'         = "$ProxyReplicas"
    '__WORKER_REPLICAS__'        = "$renderWorkerReplicas"
    '__BLOB_MIRROR_ENABLED__'    = $mirrorEnabled
    # Runtime ConfigMap seed. Deploy never writes a PrimaryWrite override (the flip is
    # triggered later, in place, by trigger-switchover.ps1). RuntimeMirrorEnabled must be a
    # bare JSON boolean (true/false), matching $mirrorEnabled.
    '__RUNTIME_MIRROR_ENABLED__' = $mirrorEnabled
    '__PROXY_CPU__'              = $ProxyCpu
    '__PROXY_MEMORY__'           = $ProxyMemory
    '__WORKER_CPU__'             = $WorkerCpu
    '__WORKER_CPU_REQUEST__'     = $WorkerCpuRequest
    '__WORKER_MEMORY__'          = $WorkerMemory
    '__WORKER_MAX_LEASES__'      = "$WorkerMaxLeasesPerDrainer"
    '__BLOB_MIRROR_LANE_COUNT__' = "$BlobMirrorLaneCount"
    '__WORKER_MAX_BULK_BATCH_SIZE__' = "$WorkerMaxBulkBatchSize"
    '__COLLATOR_ENABLED__'       = ($EnableCollator.ToString().ToLower())
    '__COLLATOR_FLUSH_INTERVAL_MS__'   = "$CollatorFlushIntervalMs"
    '__COLLATOR_FLUSH_MAX_DOCS__'      = "$CollatorFlushMaxDocs"
    '__COLLATOR_MAX_PARALLEL_COLLS__'  = "$CollatorMaxParallelCollections"
    '__COLLATOR_MAX_BULK_BATCH_SIZE__' = "$CollatorMaxBulkBatchSize"
    '__COLLATOR_MAX_BULK_PARALLELISM_PER_COLL__' = "$CollatorMaxBulkParallelismPerCollection"
    '__LB_INTERNAL__'            = $lbInternal
    # Connection string is written into stringData; YAML quoting handles any
    # special chars except embedded double quotes, so we escape them here.
    '__SECONDARY_DOCDB_CONNSTR__' = ($connString -replace '"','\"')
}
foreach ($k in $replacements.Keys) { $rendered = $rendered.Replace($k, $replacements[$k]) }
Set-Content -Path $manifestTemp -Value $rendered -Encoding UTF8 -NoNewline

try {
    # One-time transition: proxy was previously a Deployment. If it still
    # exists as one, delete it before apply so the StatefulSet can take over
    # the pod-name space without a 2x fleet overlap. No-op after transition.
    $existingProxyKind = kubectl -n $K8sNamespace get deployment $proxyAppName -o name 2>$null
    if ($existingProxyKind) {
        Write-Host "Proxy currently deployed as Deployment; deleting to make room for StatefulSet..." -ForegroundColor Yellow
        kubectl -n $K8sNamespace delete deployment $proxyAppName --wait=true --timeout=2m | Out-Null
    }

    Write-Host "Applying manifests..." -ForegroundColor Gray
    kubectl apply -f $manifestTemp
    $applyExit = $LASTEXITCODE
}
finally {
    Remove-Item -Path $manifestTemp -Force -ErrorAction Ignore
    Remove-Variable rendered, connString, secureConnString -ErrorAction Ignore
}

if ($applyExit -ne 0) {
    Write-Host "`nError: kubectl apply failed" -ForegroundColor Red
    exit 1
}

# ---------------------------------------------------------------------------
# Step 5: Wait for rollout on both deployments
# ---------------------------------------------------------------------------
Write-Host "`nStep 5: Waiting for rollouts to complete..." -ForegroundColor Yellow
kubectl -n $K8sNamespace rollout status statefulset/$proxyAppName --timeout=10m
if ($LASTEXITCODE -ne 0) { Write-Host "Warning: proxy rollout did not become healthy in time. Check 'kubectl -n $K8sNamespace describe statefulset $proxyAppName'." -ForegroundColor Yellow }
kubectl -n $K8sNamespace rollout status deployment/$workerAppName --timeout=10m
if ($LASTEXITCODE -ne 0) { Write-Host "Warning: worker rollout did not become healthy in time. Check 'kubectl -n $K8sNamespace describe deployment $workerAppName'." -ForegroundColor Yellow }

# ---------------------------------------------------------------------------
# Summary: proxy endpoint (LoadBalancer external / internal IP)
# ---------------------------------------------------------------------------
Write-Host "`nRetrieving proxy endpoint (LoadBalancer)..." -ForegroundColor Yellow

$lbIp = ''
for ($i = 0; $i -lt 60 -and [string]::IsNullOrWhiteSpace($lbIp); $i++) {
    $lbIp = kubectl -n $K8sNamespace get svc $proxyAppName -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>$null
    if ([string]::IsNullOrWhiteSpace($lbIp)) { Start-Sleep -Seconds 5 }
}

Write-Host ""
Write-Host "==========================================" -ForegroundColor Green
Write-Host "  Application deployed successfully!" -ForegroundColor Green
Write-Host "==========================================" -ForegroundColor Green
Write-Host "  AKS cluster : $aksClusterName" -ForegroundColor White
Write-Host "  Namespace   : $K8sNamespace" -ForegroundColor White
Write-Host "  Proxy app   : $proxyAppName" -ForegroundColor White
Write-Host "  Worker app  : $workerAppName" -ForegroundColor White
if ($lbIp) {
    if ($InternalIngress) {
        Write-Host "  Endpoint    : ${lbIp}:27017 (TCP, plaintext, PRIVATE Azure LB inside the VNet)" -ForegroundColor White
        Write-Host "  Reach it from a VM / App Service / peered network in the same VNet only." -ForegroundColor Yellow
    } else {
        Write-Host "  Endpoint    : ${lbIp}:27017 (TCP, plaintext, PUBLIC Azure Standard LB)" -ForegroundColor White
    }
    Write-Host "  Connect     :" -ForegroundColor Cyan
    Write-Host "    mongosh `"mongodb://<user>:<urlencoded-pwd>@${lbIp}:27017/?authMechanism=SCRAM-SHA-256&authSource=admin&directConnection=true&tls=false`"" -ForegroundColor Cyan
} else {
    Write-Host "  Endpoint    : (LoadBalancer IP still provisioning; run 'kubectl -n $K8sNamespace get svc $proxyAppName' to fetch)" -ForegroundColor Yellow
}
Write-Host "==========================================" -ForegroundColor Green
Write-Host ""
