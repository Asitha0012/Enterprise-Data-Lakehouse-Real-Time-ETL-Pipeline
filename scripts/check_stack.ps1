docker compose ps
docker exec octave-kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
docker exec octave-postgres pg_isready -U deuser -d retail_source
Write-Host "MinIO console: http://localhost:9001"
Write-Host "Kafka broker: localhost:9092"
Write-Host "PostgreSQL: localhost:5432"
