# End-to-End Verification Script for Phase 0 / Phase 1 Infrastructure
# Verifies: Docker Compose containers, PostgreSQL, Redis, Kafka (KRaft), and Kafka UI

$ErrorActionPreference = "Stop"

$ComposeFile = Join-Path $PSScriptRoot "..\docker-compose.yml"
$PgUser = if ($env:POSTGRES_USER) { $env:POSTGRES_USER } else { "flashsale" }
$PgDb = if ($env:POSTGRES_DB) { $env:POSTGRES_DB } else { "flashsale" }
$KafkaUiPort = if ($env:KAFKA_UI_PORT) { $env:KAFKA_UI_PORT } else { "8085" }

function Write-Step($msg) {
    Write-Host "`n==> $msg" -ForegroundColor Cyan
}

function Assert-Ok($msg) {
    if ($LASTEXITCODE -ne 0) {
        Write-Host "FAIL: $msg (exit code $LASTEXITCODE)" -ForegroundColor Red
        exit 1
    }
    Write-Host "PASS: $msg" -ForegroundColor Green
}

Write-Step "1. Checking container statuses"
docker compose -f $ComposeFile ps
Assert-Ok "docker compose ps"

Write-Step "2. Testing PostgreSQL readiness and query execution"
docker exec flashsale-postgres pg_isready -U $PgUser -d $PgDb
Assert-Ok "PostgreSQL pg_isready"

$PgVersion = docker exec flashsale-postgres psql -U $PgUser -d $PgDb -tAc "SELECT current_database() || ' | ' || version();"
Assert-Ok "PostgreSQL SELECT query"
Write-Host "   DB Info: $PgVersion"

Write-Step "3. Testing Redis PING and SET/GET/DEL round-trip"
$Ping = (docker exec flashsale-redis redis-cli PING).Trim()
if ($Ping -ne "PONG") { throw "Expected PONG from Redis, got: $Ping" }
Write-Host "PASS: Redis PING -> PONG" -ForegroundColor Green

docker exec flashsale-redis redis-cli SET infra:smoke "ok" EX 30 | Out-Null
Assert-Ok "Redis SET"
$Val = (docker exec flashsale-redis redis-cli GET infra:smoke).Trim()
if ($Val -ne "ok") { throw "Expected 'ok' from Redis GET, got: $Val" }
Write-Host "PASS: Redis GET -> $Val" -ForegroundColor Green

docker exec flashsale-redis redis-cli DEL infra:smoke | Out-Null
Assert-Ok "Redis DEL cleanup"

Write-Step "4. Testing Apache Kafka (KRaft) topic create / produce / consume / delete"
$TestTopic = "infra-smoke-test"
docker exec flashsale-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $TestTopic --partitions 1 --replication-factor 1 | Out-Null
Assert-Ok "Kafka topic create ($TestTopic)"

"smoke-message-1" | docker exec -i flashsale-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic $TestTopic | Out-Null
Assert-Ok "Kafka produce message"

$Consumed = docker exec flashsale-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $TestTopic --from-beginning --max-messages 1 --timeout-ms 10000
Assert-Ok "Kafka consume message"
if ($Consumed -notmatch "smoke-message-1") { throw "Expected 'smoke-message-1', got: $Consumed" }
Write-Host "   Consumed: $Consumed"

docker exec flashsale-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $TestTopic | Out-Null
Assert-Ok "Kafka topic delete cleanup"

Write-Step "5. Testing Kafka UI HTTP health endpoint"
$Health = Invoke-RestMethod -Uri "http://localhost:$KafkaUiPort/actuator/health" -TimeoutSec 10
if ($Health.status -ne "UP") { throw "Kafka UI health status is $($Health.status)" }
Write-Host "PASS: Kafka UI health -> UP (http://localhost:$KafkaUiPort)" -ForegroundColor Green

Write-Host "`nAll Phase 0 / Phase 1 infrastructure checks PASSED!" -ForegroundColor Green
