# Download Prometheus
wget https://github.com/prometheus/prometheus/releases/download/v2.55.0/prometheus-2.55.0.linux-amd64.tar.gz
tar -xvzf prometheus-2.55.0.linux-amd64.tar.gz
mv prometheus-2.55.0.linux-amd64 ~/prometheus

# Update prometheus.yml to include Spark metrics endpoint
nano ~/prometheus/prometheus.yml
# Add the following job configuration under 'scrape_configs':
  - job_name: 'spark_metrics'
    static_configs:
      - targets: ['localhost:4040']
