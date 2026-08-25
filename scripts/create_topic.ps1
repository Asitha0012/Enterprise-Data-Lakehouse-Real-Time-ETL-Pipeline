docker exec octave-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic retail_transactions --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
