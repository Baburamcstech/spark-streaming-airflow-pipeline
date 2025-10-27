#!/bin/bash

# Step 1: Go to Kafka directory
cd /opt/kafka/kafka_2.12-3.9.0 || exit

# Step 2: Format storage (only first time)
bin/kafka-storage.sh format -t $(bin/kafka-storage.sh random-uuid) -c config/kraft/server.properties

# Step 3: Start Kafka server in background
echo "Starting Kafka server..."
bin/kafka-server-start.sh config/kraft/server.properties &
KAFKA_PID=$!

# Step 4: Wait for Kafka to start up
echo "Waiting for Kafka to start..."
sleep 10

# Step 5: Create topics in another background shell
echo "Creating topics..."
bin/kafka-topics.sh --create --topic checkouts --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
bin/kafka-topics.sh --create --topic clicks --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Optional: Wait for Kafka process (so terminal doesn't exit immediately)
wait $KAFKA_PID
