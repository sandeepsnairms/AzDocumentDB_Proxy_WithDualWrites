$ErrorActionPreference = 'Stop'
$Loc = 'westus2'
$Rg  = '<resource-group>'
$suffix = -join ((48..57) + (97..122) | Get-Random -Count 6 | ForEach-Object {[char]$_})
$Storage = "dwpblobload$suffix"
$Acr     = "dwpblobloadacr$suffix"
$Uami    = '<uami-name>'
Write-Host "Provisioning: RG=$Rg Loc=$Loc Storage=$Storage Acr=$Acr Uami=$Uami"

az group create -n $Rg -l $Loc -o none
az storage account create -g $Rg -n $Storage -l $Loc --sku Standard_LRS --kind StorageV2 --allow-blob-public-access false --allow-shared-key-access false -o none
az acr create -g $Rg -n $Acr -l $Loc --sku Basic --admin-enabled false -o none
az identity create -g $Rg -n $Uami -l $Loc -o none

$accountUri  = "https://$Storage.blob.core.windows.net/"
$uamiId      = az identity show -g $Rg -n $Uami --query id -o tsv
$uamiClient  = az identity show -g $Rg -n $Uami --query clientId -o tsv
$uamiPrinc   = az identity show -g $Rg -n $Uami --query principalId -o tsv
$storageId   = az storage account show -g $Rg -n $Storage --query id -o tsv
$acrId       = az acr show -g $Rg -n $Acr --query id -o tsv
$loginServer = az acr show -g $Rg -n $Acr --query loginServer -o tsv

az role assignment create --assignee-object-id $uamiPrinc --assignee-principal-type ServicePrincipal --role 'Storage Blob Data Contributor' --scope $storageId -o none
az role assignment create --assignee-object-id $uamiPrinc --assignee-principal-type ServicePrincipal --role AcrPull --scope $acrId -o none

$state = [pscustomobject]@{
  Loc=$Loc; Rg=$Rg; Storage=$Storage; Acr=$Acr; Uami=$Uami
  AccountUri=$accountUri; UamiId=$uamiId; UamiClient=$uamiClient; UamiPrinc=$uamiPrinc
  StorageId=$storageId; AcrId=$acrId; LoginServer=$loginServer
}
$state | ConvertTo-Json | Set-Content -Path "$env:TEMP\dwp-blobload-state.json"
Write-Host "`nState saved to $env:TEMP\dwp-blobload-state.json"
$state | Format-List
