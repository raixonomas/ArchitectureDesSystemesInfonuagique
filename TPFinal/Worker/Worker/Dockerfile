FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY *.csproj ./
RUN dotnet restore
COPY . ./
RUN dotnet publish -c Release -o /app --no-restore

FROM mcr.microsoft.com/dotnet/runtime:10.0
WORKDIR /app
COPY --from=build /app ./
USER app
ENV KAFKA_BOOTSTRAP=kafka:9092 \
    KAFKA_TOPIC=machine-events \
    KAFKA_GROUP_ID=workers-machines \
    MONGO_URI="mongodb://mongo:27017/?replicaSet=rs0"
ENTRYPOINT ["dotnet", "MachineWorker.dll"]