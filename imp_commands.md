# 🧭 Go to Kafka installation directory
cd /opt/kafka/kafka_2.12-3.9.0

# 🧩 Format Kafka storage for KRaft mode (run only once)
bin/kafka-storage.sh format -t $(bin/kafka-storage.sh random-uuid) -c config/kraft/server.properties

# 🚀 Start Kafka server (KRaft mode)
kafka-server-start.sh /opt/kafka/kafka_2.12-3.9.0/config/kraft/server.properties

# ✅ (Optional) Check if Kafka process is running
ps aux | grep kafka

# 📋 List all topics in Kafka
kafka-topics.sh --list --bootstrap-server localhost:9092

# ➕ Create a new topic named 'checkouts'
kafka-topics.sh --create --topic checkouts --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# ➕ Create a new topic named 'clicks'
kafka-topics.sh --create --topic clicks --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# 🔍 Describe the created topic
kafka-topics.sh --describe --topic test-topic --bootstrap-server localhost:9092

# 📨 Start a producer to publish messages to 'checkouts'
kafka-console-producer.sh --topic checkouts --bootstrap-server localhost:9092

# 📨 Start a producer to publish messages to 'checkouts'
kafka-console-producer.sh --topic clicks --bootstrap-server localhost:9092


# (Now type messages manually, press Enter after each, and Ctrl+C to exit)

# 📥 Start a consumer to read messages from 'test-topic'
kafka-console-consumer.sh --topic clicks --bootstrap-server localhost:9092 --from-beginning

# 🗑️ (Optional) Delete the topic when no longer needed
kafka-topics.sh --delete --topic clicks --bootstrap-server localhost:9092


kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic clicks --from-beginning
# Checking kafka running or not
ps -ef | grep kafka.Kafka

# Stoping kafka server
/opt/kafka/kafka_2.12-3.9.0/bin/kafka-server-stop.sh



Mysql start command
sudo mysql -u root -p


Grafana commands:
sudo apt install -y grafana
sudo systemctl start grafana-server
sudo systemctl enable grafana-server


# Sending log to prometheus
spark-submit \
  --conf spark.metrics.conf.*.sink.prometheusServlet.class=org.apache.spark.metrics.sink.PrometheusServlet \
  --conf spark.metrics.conf.*.sink.prometheusServlet.path=/metrics/prometheus \
  --conf spark.metrics.conf.master.sink.prometheusServlet.path=/metrics/prometheus \
  --conf spark.metrics.conf.applications.sink.prometheusServlet.path=/metrics/prometheus \
  --conf spark.ui.prometheus.enabled=true \
  --name checkout_stream_job \
  your_script.py


<!-- prometheus command -->
sudo systemctl start prometheus
sudo systemctl status prometheus
<!-- If update any thing in prometheus file -->
sudo systemctl reload prometheus

<!-- Manual editing Prometheus configuration

Open the file: -->

sudo nano /etc/prometheus/prometheus.yml