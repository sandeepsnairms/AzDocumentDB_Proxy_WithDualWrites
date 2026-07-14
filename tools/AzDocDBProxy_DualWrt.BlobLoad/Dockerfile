# syntax=docker/dockerfile:1.7
# ----------------------------------------------------------------------------
# AzDocDBProxy_DualWrt.BlobLoad — standalone load generator for the blob-log
# transport. Designed to run in-region (ACI / ACA Job / AKS pod) co-located
# with the target Storage account.
#
# Build context MUST be the repository root. Build with:
#
#   az acr build --registry <acr> --image dwp-blob-load:<tag> \
#                --file tools/AzDocDBProxy_DualWrt.BlobLoad/Dockerfile .
# ----------------------------------------------------------------------------

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

# Restore-layer: copy only manifests so package restore is cached.
COPY global.json nuget.config Directory.Build.props Directory.Packages.props ./
COPY src/AzDocDBProxy_DualWrt.Core/AzDocDBProxy_DualWrt.Core.csproj src/AzDocDBProxy_DualWrt.Core/
COPY src/AzDocDBProxy_DualWrt.Mirror.Blob/AzDocDBProxy_DualWrt.Mirror.Blob.csproj src/AzDocDBProxy_DualWrt.Mirror.Blob/
COPY src/AzDocDBProxy_DualWrt.Worker/AzDocDBProxy_DualWrt.Worker.csproj src/AzDocDBProxy_DualWrt.Worker/
COPY tools/AzDocDBProxy_DualWrt.BlobLoad/AzDocDBProxy_DualWrt.BlobLoad.csproj tools/AzDocDBProxy_DualWrt.BlobLoad/

RUN dotnet restore tools/AzDocDBProxy_DualWrt.BlobLoad/AzDocDBProxy_DualWrt.BlobLoad.csproj

# Source-layer: copy projects and publish.
COPY src/AzDocDBProxy_DualWrt.Core/ src/AzDocDBProxy_DualWrt.Core/
COPY src/AzDocDBProxy_DualWrt.Mirror.Blob/ src/AzDocDBProxy_DualWrt.Mirror.Blob/
COPY src/AzDocDBProxy_DualWrt.Worker/ src/AzDocDBProxy_DualWrt.Worker/
COPY tools/AzDocDBProxy_DualWrt.BlobLoad/ tools/AzDocDBProxy_DualWrt.BlobLoad/

RUN dotnet publish tools/AzDocDBProxy_DualWrt.BlobLoad/AzDocDBProxy_DualWrt.BlobLoad.csproj \
      --configuration Release \
      --no-restore \
      --output /app/publish

# ----------------------------------------------------------------------------
# Runtime: .NET runtime image (framework-dependent, no AOT).
# ----------------------------------------------------------------------------
FROM mcr.microsoft.com/dotnet/runtime:10.0 AS runtime
WORKDIR /app

COPY --from=build /app/publish ./
USER 1654:1654

ENTRYPOINT ["dotnet", "dwp-blob-load.dll"]
