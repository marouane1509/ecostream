# =====================================================================
#  Cree les 4 topics EcoStream (version Windows PowerShell).
#  Relancable sans risque (--if-not-exists).
#  Usage (depuis la racine du depot, Kafka demarre) :
#    powershell -ExecutionPolicy Bypass -File infra\create_topics.ps1
# =====================================================================
$ErrorActionPreference = "Stop"

$Container   = if ($env:KAFKA_CONTAINER)  { $env:KAFKA_CONTAINER }  else { "ecostream-kafka" }
$Partitions  = if ($env:KAFKA_PARTITIONS) { $env:KAFKA_PARTITIONS } else { "2" }
$Bootstrap   = "localhost:9092"
$Replication = "1"
$Topics      = @("environment.raw", "environment.clean", "environment.alerts", "environment.rejects")
$KBin        = "/opt/kafka/bin"

$running = docker ps --format "{{.Names}}" | Where-Object { $_ -eq $Container }
if (-not $running) {
    Write-Host "ERREUR : le conteneur $Container ne tourne pas."
    Write-Host "Lancer d'abord : docker compose --env-file .env -f infra/docker-compose.yml up -d"
    exit 1
}

Write-Host "Attente de Kafka..."
$ready = $false
for ($i = 1; $i -le 30; $i++) {
    docker exec $Container "$KBin/kafka-broker-api-versions.sh" --bootstrap-server $Bootstrap *> $null
    if ($LASTEXITCODE -eq 0) { $ready = $true; break }
    Start-Sleep -Seconds 2
}
if (-not $ready) {
    Write-Host "ERREUR : Kafka ne repond pas apres 60 s (voir : docker logs $Container)"
    exit 1
}

foreach ($t in $Topics) {
    docker exec $Container "$KBin/kafka-topics.sh" --bootstrap-server $Bootstrap `
        --create --if-not-exists --topic $t `
        --partitions $Partitions --replication-factor $Replication
    if ($LASTEXITCODE -ne 0) { Write-Host "ERREUR sur $t"; exit 1 }
    Write-Host "OK : $t"
}

Write-Host "`n== Topics existants =="
docker exec $Container "$KBin/kafka-topics.sh" --bootstrap-server $Bootstrap --list
Write-Host "`n== Detail de environment.raw =="
docker exec $Container "$KBin/kafka-topics.sh" --bootstrap-server $Bootstrap --describe --topic environment.raw
