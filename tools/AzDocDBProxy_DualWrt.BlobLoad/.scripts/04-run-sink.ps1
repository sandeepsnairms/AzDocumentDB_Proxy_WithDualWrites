$ErrorActionPreference = 'Stop'
$Rg          = '<resource-group>'
$Loc         = 'westus2'
$Image       = '<acr-name>.azurecr.io/dwp-blob-load:v1'
$AccountUri  = 'https://<storage-account>.blob.core.windows.net/'
$Container   = 'load-20m-split'
$N           = 20000000
$UamiId      = '/subscriptions/<subscription-id>/resourcegroups/<resource-group>/providers/Microsoft.ManagedIdentity/userAssignedIdentities/<uami-name>'
$UamiClient  = '<uami-client-id>'
$AciName     = 'dwp-blobload-sink'

Write-Host "Launching SINK ACI: $AciName image=$Image N=$N container=$Container"
az container create `
  -g $Rg -n $AciName -l $Loc `
  --image $Image `
  --acr-identity $UamiId `
  --assign-identity $UamiId `
  --cpu 4 --memory 16 `
  --os-type Linux --restart-policy Never `
  --environment-variables AZURE_CLIENT_ID=$UamiClient BLOBLOAD_ACCOUNT_URI=$AccountUri BLOBLOAD_N=$N BLOBLOAD_MODE=sink `
  --command-line "dotnet dwp-blob-load.dll --container $Container --replica-id R0 --lanes 8 --batch-size 200 --flush-interval-ms 25 --payload-size 64 --timeout-min 60" `
  -o table
