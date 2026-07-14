// ----------------------------------------------------------------------------
// AzDocDBProxy_DualWrt - Azure Kubernetes Service deployment (blob-log design).
//
// Design points:
//   * Transport is a blob-log in the storage account (identical to ACA).
//   * ONE user-assigned managed identity is shared by proxy + worker pods via
//     AKS Workload Identity (federated credential -> k8s ServiceAccount).
//   * No Key Vault. Secondary DocumentDB connection string is stored as a
//     kubernetes Secret in the workload namespace and env-injected as
//     Mongo__Uri via valueFrom.secretKeyRef. (Azure DocumentDB has no
//     wire-protocol MI support, so a connection string is unavoidable; the
//     k8s Secret removes the KV round-trip and the KV RBAC surface.)
//
// Two workloads on the cluster:
//   * dwp-proxy   - Deployment + Service type=LoadBalancer (TCP :27017,
//                   Azure Standard LB with 60 min idle timeout + TCP reset +
//                   TCP health probe; matches VMSS/MongoVM LB knobs).
//   * dwp-worker  - Deployment, no Service, drains blob-log to secondary.
//
// This template provisions ONLY the Azure resources (cluster, ACR, storage,
// UAMI, role assignments, federated credentials). The deploy script applies
// the k8s manifests (Deployment/Service/Secret/ServiceAccount) in a second
// pass after building images and prompting for the secondary connection
// string.
// ----------------------------------------------------------------------------

targetScope = 'resourceGroup'

@description('Azure region. Defaults to the resource group location.')
param location string = resourceGroup().location

@description('Owner tag (email/alias) applied to every resource.')
param ownerTag string

@description('Short alphanumeric prefix used to derive resource names. 3-8 chars, lowercase.')
@minLength(3)
@maxLength(8)
param namePrefix string = 'dwp'

@description('Blob container used as the mirror log. Written by the proxy, drained by the worker.')
param mirrorContainerName string = 'dwp-mirror-log'

@description('Kubernetes namespace the workload runs in. Federated credential is bound to <k8sNamespace>:<serviceAccountName>.')
param k8sNamespace string = 'dwp'

@description('Kubernetes ServiceAccount name used by proxy + worker pods. Federated credential subject binds to system:serviceaccount:<k8sNamespace>:<serviceAccountName>.')
param serviceAccountName string = 'dwp-sa'

// ---- AKS sizing / networking ----------------------------------------------

@description('Kubernetes version. Leave empty for the current AKS default.')
param kubernetesVersion string = ''

@description('SKU tier for the AKS cluster. Free = best-effort, Standard = uptime SLA.')
@allowed([ 'Free', 'Standard' ])
param aksSkuTier string = 'Free'

@description('System node pool VM size (runs system pods only). Small is fine.')
param systemNodeVmSize string = 'Standard_D2s_v5'

@description('System node pool count. Two is the minimum for HA of system pods.')
@minValue(1)
@maxValue(5)
param systemNodeCount int = 2

@description('Workload (user) node pool VM size. Sized for the proxy container (2 vCPU / 4 GiB per pod + overhead).')
param workloadNodeVmSize string = 'Standard_D4s_v5'

@description('Workload node pool count. Should be >= proxyReplicas so pods spread across nodes with anti-affinity.')
@minValue(1)
@maxValue(20)
param workloadNodeCount int = 3

@description('When true, the AKS API server is created as a private cluster (no public API endpoint).')
param privateCluster bool = false

@description('When true, the proxy Service uses an internal Azure LB (VNet-only). When false, a public Standard LB. The k8s Service annotation is emitted by the deploy script based on this switch.')
param internalIngress bool = false

// ---- Derived names ---------------------------------------------------------

var suffix                 = uniqueString(resourceGroup().id)
var acrName                = toLower('${namePrefix}acr${suffix}')
var storageAccountName     = toLower(replace('${namePrefix}st${suffix}', '-', ''))
var lawName                = '${namePrefix}-law-${suffix}'
var aksName                = '${namePrefix}-aks'
var sharedUamiName         = '${namePrefix}-mi'
var federatedCredName      = '${namePrefix}-fedcred'

var commonTags = {
  Owner: ownerTag
  Project: 'AzDocDBProxy_DualWrt'
  Workload: 'aks-bloblog'
  ManagedBy: 'bicep'
}

var roleIds = {
  acrPull: '7f951dda-4ed3-4680-a7ca-43fe172d538d'
  storageBlobDataContributor: 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
}

// ---- Shared user-assigned managed identity (workload identity) -------------
//
// One identity for proxy AND worker. Bound to the k8s ServiceAccount
// system:serviceaccount:<k8sNamespace>:<serviceAccountName> via a federated
// credential against the cluster OIDC issuer. Both pods need:
//   * Storage Blob Data Contributor on the storage account (proxy = writer +
//     lease holder for R{ReplicaId}/... folders; worker = reader + lease
//     holder + optional delete-after-apply).
// ACR pull is handled by the cluster's kubelet identity separately (see
// kubeletAcrPull below); pod identity is only for data-plane access.

resource sharedMi 'Microsoft.ManagedIdentity/userAssignedIdentities@2023-01-31' = {
  name: sharedUamiName
  location: location
  tags: commonTags
}

// ---- Container registry ---------------------------------------------------

resource acr 'Microsoft.ContainerRegistry/registries@2023-11-01-preview' = {
  name: acrName
  location: location
  tags: commonTags
  sku: { name: 'Standard' }
  properties: {
    adminUserEnabled: false
    publicNetworkAccess: 'Enabled'
  }
}

// ---- Storage account + blob-log container ---------------------------------
//
// Same shape as the ACA deployment: managed-identity-only, one container for
// the mirror log. Proxy writes under R{ReplicaId}/L{lane}/{seq}.bin; worker
// leases R{...} folder prefixes.

resource storageAccount 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageAccountName
  location: location
  tags: commonTags
  sku: { name: 'Standard_LRS' }
  kind: 'StorageV2'
  properties: {
    accessTier: 'Hot'
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false
    supportsHttpsTrafficOnly: true
    publicNetworkAccess: 'Enabled'
    networkAcls: { defaultAction: 'Allow', bypass: 'AzureServices' }
  }
}

resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storageAccount
  name: 'default'
  properties: {
    deleteRetentionPolicy: { enabled: true, days: 7 }
  }
}

resource mirrorContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  parent: blobService
  name: mirrorContainerName
  properties: { publicAccess: 'None' }
}

resource sharedBlobContribOnStorage 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storageAccount
  name: guid(storageAccount.id, sharedMi.id, roleIds.storageBlobDataContributor)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleIds.storageBlobDataContributor)
    principalId: sharedMi.properties.principalId
    principalType: 'ServicePrincipal'
  }
}

// ---- Log Analytics workspace ----------------------------------------------

resource law 'Microsoft.OperationalInsights/workspaces@2022-10-01' = {
  name: lawName
  location: location
  tags: commonTags
  properties: {
    sku: { name: 'PerGB2018' }
    retentionInDays: 30
    features: { enableLogAccessUsingOnlyResourcePermissions: true }
  }
}

// ---- AKS cluster ----------------------------------------------------------
//
// Uses Azure CNI Overlay + Azure network policy + Standard Load Balancer.
// Workload Identity + OIDC issuer are enabled so pods can federate against
// the shared UAMI without any secrets. Kubelet identity is system-assigned
// on the cluster and gets AcrPull below.

resource aks 'Microsoft.ContainerService/managedClusters@2024-05-01' = {
  name: aksName
  location: location
  tags: commonTags
  identity: {
    type: 'SystemAssigned'
  }
  sku: {
    name: 'Base'
    tier: aksSkuTier
  }
  properties: {
    kubernetesVersion: empty(kubernetesVersion) ? null : kubernetesVersion
    dnsPrefix: '${namePrefix}-${suffix}'
    enableRBAC: true
    disableLocalAccounts: false
    oidcIssuerProfile: {
      enabled: true
    }
    securityProfile: {
      workloadIdentity: {
        enabled: true
      }
    }
    apiServerAccessProfile: {
      enablePrivateCluster: privateCluster
    }
    networkProfile: {
      networkPlugin: 'azure'
      networkPluginMode: 'overlay'
      networkPolicy: 'azure'
      loadBalancerSku: 'standard'
      serviceCidr: '10.100.0.0/16'
      dnsServiceIP: '10.100.0.10'
    }
    agentPoolProfiles: [
      {
        name: 'system'
        mode: 'System'
        osType: 'Linux'
        vmSize: systemNodeVmSize
        count: systemNodeCount
        type: 'VirtualMachineScaleSets'
        osDiskSizeGB: 64
        maxPods: 60
      }
      {
        name: 'workload'
        mode: 'User'
        osType: 'Linux'
        vmSize: workloadNodeVmSize
        count: workloadNodeCount
        type: 'VirtualMachineScaleSets'
        osDiskSizeGB: 64
        maxPods: 60
        nodeLabels: {
          workload: 'dwp'
        }
      }
    ]
    addonProfiles: {
      omsagent: {
        enabled: true
        config: {
          logAnalyticsWorkspaceResourceID: law.id
        }
      }
    }
  }
}

// AcrPull for the cluster's kubelet identity so nodes can pull images.
resource kubeletAcrPull 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: acr
  name: guid(acr.id, aks.id, 'KubeletAcrPull')
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleIds.acrPull)
    principalId: aks.properties.identityProfile.kubeletidentity.objectId
    principalType: 'ServicePrincipal'
  }
}

// Federated identity credential: binds the shared UAMI to the k8s SA.
// Subject MUST be system:serviceaccount:<namespace>:<sa-name>. Audience is
// fixed to api://AzureADTokenExchange (Workload Identity requirement).
resource sharedMiFedCred 'Microsoft.ManagedIdentity/userAssignedIdentities/federatedIdentityCredentials@2023-01-31' = {
  parent: sharedMi
  name: federatedCredName
  properties: {
    issuer: aks.properties.oidcIssuerProfile.issuerURL
    subject: 'system:serviceaccount:${k8sNamespace}:${serviceAccountName}'
    audiences: [ 'api://AzureADTokenExchange' ]
  }
}

// ---- Outputs --------------------------------------------------------------

output acrName string = acr.name
output acrLoginServer string = acr.properties.loginServer
output sharedManagedIdentityName string = sharedMi.name
output sharedManagedIdentityClientId string = sharedMi.properties.clientId
output storageAccountName string = storageAccount.name
output mirrorContainerName string = mirrorContainer.name
output aksClusterName string = aks.name
output aksOidcIssuerUrl string = aks.properties.oidcIssuerProfile.issuerURL
output k8sNamespace string = k8sNamespace
output serviceAccountName string = serviceAccountName
output ingressIsInternal bool = internalIngress
