# syntax=docker/dockerfile:1.7
# ----------------------------------------------------------------------------
# AzDocDBProxy_DualWrt.Worker — Service Bus session consumer + Mongo bulk
# applier. NOT NativeAOT (MongoDB.Driver 3.5.0 is reflection-heavy).
#
# Build context MUST be the repository root. Build with:
#
#   az acr build --registry <acr> --image dwp-worker:<tag> \
#                --file src/AzDocDBProxy_DualWrt.Worker/Dockerfile .
# ----------------------------------------------------------------------------

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY global.json nuget.config Directory.Build.props Directory.Packages.props ./
COPY src/AzDocDBProxy_DualWrt.Core/AzDocDBProxy_DualWrt.Core.csproj src/AzDocDBProxy_DualWrt.Core/
COPY src/AzDocDBProxy_DualWrt.Mirror.Blob/AzDocDBProxy_DualWrt.Mirror.Blob.csproj src/AzDocDBProxy_DualWrt.Mirror.Blob/
COPY src/AzDocDBProxy_DualWrt.Worker/AzDocDBProxy_DualWrt.Worker.csproj src/AzDocDBProxy_DualWrt.Worker/

RUN dotnet restore src/AzDocDBProxy_DualWrt.Worker/AzDocDBProxy_DualWrt.Worker.csproj

COPY src/AzDocDBProxy_DualWrt.Core/ src/AzDocDBProxy_DualWrt.Core/
COPY src/AzDocDBProxy_DualWrt.Mirror.Blob/ src/AzDocDBProxy_DualWrt.Mirror.Blob/
COPY src/AzDocDBProxy_DualWrt.Worker/ src/AzDocDBProxy_DualWrt.Worker/

RUN dotnet publish src/AzDocDBProxy_DualWrt.Worker/AzDocDBProxy_DualWrt.Worker.csproj \
      --configuration Release \
      --no-restore \
      --output /app/publish

# ----------------------------------------------------------------------------
# Runtime: .NET runtime image (no ASP.NET needed).
# ----------------------------------------------------------------------------
FROM mcr.microsoft.com/dotnet/runtime:10.0 AS runtime
WORKDIR /app

COPY --from=build /app/publish ./
USER 1654:1654

ENTRYPOINT ["dotnet", "AzDocDBProxy_DualWrt.Worker.dll"]
