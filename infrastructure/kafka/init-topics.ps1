$ErrorActionPreference = "Stop"

$topics = @(
    @{
        Name = "creator.chat.signals.v1"
        Partitions = 6
        RetentionMs = 21600000
    },
    @{
        Name = "creator.stream.snapshots.v1"
        Partitions = 3
        RetentionMs = 86400000
    },
    @{
        Name = "creator.source.health.v1"
        Partitions = 1
        RetentionMs = 86400000
    },
    @{
        Name = "creator.dlq.v1"
        Partitions = 1
        RetentionMs = 86400000
    }
)

foreach ($topic in $topics) {
    Write-Host "Initializing topic: $($topic.Name)"

    docker compose exec -T kafka `
        /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server kafka:9092 `
        --create `
        --if-not-exists `
        --topic $topic.Name `
        --partitions $topic.Partitions `
        --replication-factor 1 `
        --config "retention.ms=$($topic.RetentionMs)" `
        --config "cleanup.policy=delete" `
        --config "segment.ms=300000" `
        --config "min.insync.replicas=1"

    if ($LASTEXITCODE -ne 0) {
        throw "Failed to initialize topic: $($topic.Name)"
    }
}

Write-Host "Kafka topic initialization completed."