# Download and extract Kafka
wget https://downloads.apache.org/kafka/3.7.1/kafka_2.13-3.7.1.tgz
tar -xvzf kafka_2.13-3.7.1.tgz
mv kafka_2.13-3.7.1 ~/kafka

# Start Zookeeper and Kafka servers
cd ~/kafka
bin/zookeeper-server-start.sh config/zookeeper.properties &
bin/kafka-server-start.sh config/server.properties &

# Verify Kafka installation by creating a test topic
bin/kafka-topics.sh --create --topic test-topic --bootstrap-server localhost:9092