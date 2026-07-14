# syntax=docker/dockerfile:1.7
# ----------------------------------------------------------------------------
# AzDocDBProxy_DualWrt — Mongo-wire TCP proxy (NativeAOT, linux-x64).
#
# Build context MUST be the repository root (so this Dockerfile can see the
# solution-level Directory.*.props and the Core project). Build with:
#
#   az acr build --registry <acr> --image dwp-proxy:<tag> \
#                --file src/AzDocDBProxy_DualWrt/Dockerfile .
# ----------------------------------------------------------------------------

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

# NativeAOT requires a host toolchain (clang + zlib headers).
RUN apt-get update \
 && apt-get install -y --no-install-recommends clang zlib1g-dev \
 && rm -rf /var/lib/apt/lists/*

# Restore-layer: copy only manifests so package restore is cached.
COPY global.json nuget.config Directory.Build.props Directory.Packages.props ./
COPY src/AzDocDBProxy_DualWrt.Core/AzDocDBProxy_DualWrt.Core.csproj src/AzDocDBProxy_DualWrt.Core/
COPY src/AzDocDBProxy_DualWrt.Mirror.Blob/AzDocDBProxy_DualWrt.Mirror.Blob.csproj src/AzDocDBProxy_DualWrt.Mirror.Blob/
COPY src/AzDocDBProxy_DualWrt/AzDocDBProxy_DualWrt.csproj src/AzDocDBProxy_DualWrt/

RUN dotnet restore src/AzDocDBProxy_DualWrt/AzDocDBProxy_DualWrt.csproj \
      --runtime linux-x64

# Source-layer: copy the projects and publish.
COPY src/AzDocDBProxy_DualWrt.Core/ src/AzDocDBProxy_DualWrt.Core/
COPY src/AzDocDBProxy_DualWrt.Mirror.Blob/ src/AzDocDBProxy_DualWrt.Mirror.Blob/
COPY src/AzDocDBProxy_DualWrt/ src/AzDocDBProxy_DualWrt/

# NativeAOT publish is disabled here (MongoDB.Bson 3.5.0 trips IL3053/IL2104).
# Self-contained, single-file, framework-bundled — runtime-deps base still works.
RUN dotnet publish src/AzDocDBProxy_DualWrt/AzDocDBProxy_DualWrt.csproj \
      --configuration Release \
      --runtime linux-x64 \
      --no-restore \
      --self-contained true \
      -p:PublishAot=false \
      -p:PublishTrimmed=false \
      -p:IsAotCompatible=false \
      -p:IsTrimmable=false \
      -p:EnableAotAnalyzer=false \
      -p:EnableTrimAnalyzer=false \
      -p:EnableSingleFileAnalyzer=false \
      -p:PublishSingleFile=true \
      -p:IncludeNativeLibrariesForSelfExtract=true \
      -p:DebugType=None \
      -p:DebugSymbols=false \
      --output /app/publish

# ----------------------------------------------------------------------------
# Runtime: AOT binary needs only runtime-deps (no full .NET runtime).
# ----------------------------------------------------------------------------
FROM mcr.microsoft.com/dotnet/runtime-deps:10.0 AS runtime
WORKDIR /app

COPY --from=build /app/publish ./

# Mongo wire-protocol listener (matches Listener:Port in appsettings.json).
EXPOSE 27017

# Spill journal lives at /var/lib/dwp/spill — mounted as emptyDir from K8s.
RUN mkdir -p /var/lib/dwp/spill && chown -R 1654:1654 /var/lib/dwp /app
USER 1654:1654

ENTRYPOINT ["./AzDocDBProxy_DualWrt"]
