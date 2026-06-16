FROM mcr.microsoft.com/dotnet/sdk:9.0 AS build
WORKDIR /src
COPY ["src/KafkaDotnet.SharedKernel/KafkaDotnet.SharedKernel.csproj",          "KafkaDotnet.SharedKernel/"]
COPY ["src/KafkaDotnet.Contracts/KafkaDotnet.Contracts.csproj",                "KafkaDotnet.Contracts/"]
COPY ["src/KafkaDotnet.Domain/KafkaDotnet.Domain.csproj",                      "KafkaDotnet.Domain/"]
COPY ["src/KafkaDotnet.Infrastructure/KafkaDotnet.Infrastructure.csproj",       "KafkaDotnet.Infrastructure/"]
COPY ["src/KafkaDotnet.NotificationService/KafkaDotnet.NotificationService.csproj", "KafkaDotnet.NotificationService/"]
RUN dotnet restore "KafkaDotnet.NotificationService/KafkaDotnet.NotificationService.csproj"
COPY src/ .
RUN dotnet publish "KafkaDotnet.NotificationService/KafkaDotnet.NotificationService.csproj" -c Release -o /app/publish

FROM mcr.microsoft.com/dotnet/aspnet:9.0 AS runtime
WORKDIR /app
RUN adduser --disabled-password --gecos "" appuser && chown -R appuser /app
USER appuser
COPY --from=build /app/publish .
EXPOSE 8080
ENTRYPOINT ["dotnet", "KafkaDotnet.NotificationService.dll"]
