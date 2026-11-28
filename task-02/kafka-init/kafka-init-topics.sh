set -e
until /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server broker-1:9092; do
echo "Waiting for Kafka..."
sleep 2
done
/opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:9092 --create --if-not-exists \
--topic events --partitions 3 --replication-factor 3 \
--config min.insync.replicas=2
/opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:9092 --create --if-not-exists \
--topic events.dlt --partitions 3 --replication-factor 3
echo "Topics created"