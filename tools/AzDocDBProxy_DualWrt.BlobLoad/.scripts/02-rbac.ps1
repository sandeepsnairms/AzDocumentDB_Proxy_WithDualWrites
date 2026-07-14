$ErrorActionPreference = 'Stop'
$uamiPrinc = az identity show -g <resource-group> -n <uami-name> --query principalId -o tsv
$storageId = az storage account show -g <resource-group> -n <storage-account> --query id -o tsv
$acrId     = az acr show -g <resource-group> -n <acr-name> --query id -o tsv
Write-Host "UAMI principal: $uamiPrinc"
Write-Host "Storage scope:  $storageId"
Write-Host "ACR scope:      $acrId"

az role assignment create --assignee-object-id $uamiPrinc --assignee-principal-type ServicePrincipal --role 'Storage Blob Data Contributor' --scope $storageId -o none
Write-Host "+ Storage Blob Data Contributor granted"

az role assignment create --assignee-object-id $uamiPrinc --assignee-principal-type ServicePrincipal --role AcrPull --scope $acrId -o none
Write-Host "+ AcrPull granted"
