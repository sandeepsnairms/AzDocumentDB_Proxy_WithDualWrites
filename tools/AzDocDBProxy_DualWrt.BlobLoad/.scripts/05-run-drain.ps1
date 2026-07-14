$ErrorActionPreference = 'Stop'
$Rg          = '<resource-group>'
$Loc         = 'westus2'
$Image       = '<acr-name>.azurecr.io/dwp-blob-load:v1'
$AccountUri  = 'https://<storage-account>.blob.core.windows.net/'
$Container   = 'load-20m-split'
$N           = 20000000
$UamiId      = '/subscriptions/<subscription-id>/resourcegroups/<resource-group>/providers/Microsoft.ManagedIdentity/userAssignedIdentities/<uami-name>'
$UamiClient  = '<uami-client-id>'
$AciName     = 'dwp-blobload-drain'

# Clean any previous drain pod.
az container delete -g $Rg -n $AciName --yes -o none 2>$null | Out-Null

Write-Host "Launching DRAIN ACI: $AciName image=$Image N=$N container=$Container"
az container create `
  -g $Rg -n $AciName -l $Loc `
  --image $Image `
  --acr-identity $UamiId `
  --assign-identity $UamiId `
  --cpu 4 --memory 8 `
  --os-type Linux --restart-policy Never `
  --environment-variables AZURE_CLIENT_ID=$UamiClient BLOBLOAD_ACCOUNT_URI=$AccountUri BLOBLOAD_N=$N BLOBLOAD_MODE=drain `
  --command-line "dotnet dwp-blob-load.dll --container $Container --lanes 8 --reader-poll-ms 25 --janitor-interval-s 1 --timeout-min 60" `
  -o table
