spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,mysql:mysql-connector-java:8.0.33 \
  --conf spark.metrics.conf.*.sink.prometheusServlet.class=org.apache.spark.metrics.sink.PrometheusServlet \
  --conf spark.metrics.conf.*.sink.prometheusServlet.path=/metrics/prometheus \
  --conf spark.metrics.conf.master.sink.prometheusServlet.path=/metrics/prometheus \
  --conf spark.metrics.conf.applications.sink.prometheusServlet.path=/metrics/prometheus \
  --conf spark.ui.prometheus.enabled=true \
  --name checkout-attribution-job \
  /home/babump/AWS_Data_Engineer/spark_streaming_airflow/code/checkout_attribution_ss.py