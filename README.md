## 🛒 Project Overview

In a real-world e-commerce platform, understanding what drives a customer’s purchase is crucial. Every day, users interact with multiple product pages before finally making a purchase. The key challenge is to identify which click (or interaction) actually led to a checkout.

This project focuses on solving that challenge using real-time streaming data from two key sources:

   * Click Stream: Captures user clicks or product views on the website.

   * Checkout Stream: Records successful purchases made by users.

By processing these continuous data streams using Apache Kafka and Apache Spark Structured Streaming, we perform First Click Attribution — meaning we connect each purchase to the first click event that initiated the customer’s journey.

This type of analysis helps e-commerce platforms understand user behavior, measure campaign performance, and make smarter marketing decisions — all in real time.

## 🎯 Project Objectives

To achieve meaningful insights from the streaming data, the project focuses on three main objectives:

### 1. Enrich Checkout Data with User Information

   * Each checkout record is enriched with the corresponding user details (such as name) fetched from a transactional database.

   * This ensures that every purchase event is linked to a specific user profile.

### 2. Perform Click Attribution

   * For every product checkout, the goal is to identify which click event led to that purchase.

   * We use the First Click Attribution approach, where the earliest click made by the user on that product within the previous one hour is considered the influencing click for that checkout.

### 3. Store the Attributed Results

   * The final enriched and attributed checkout data (including user details and the matched click event) is written to an output table for analytics, reporting, or further downstream processing.


## ⚙️ Prerequisites and Setup Guide

Before running this project, make sure your Linux environment is properly configured with the required components. This ensures that Spark Streaming, Kafka, Prometheus, and Grafana work together seamlessly.

1. Install Apache Spark (./spark_streaming_airflow/prerequisites_intallation/spark_installation.sh)

If Apache Spark is not already installed, follow these steps:

2. Install Apache Kafka (./spark_streaming_airflow/prerequisites_intallation/kafka_installation.sh)

If Kafka is not installed, follow these steps:

3. Install and Configure Prometheus (./spark_streaming_airflow/prerequisites_intallation/prometheus_installation.sh)

Prometheus collects metrics from Spark and exports them to Grafana.

4. Install Grafana (./spark_streaming_airflow/prerequisites_intallation/grafana_installation.sh)

Grafana is used to visualize real-time Spark metrics collected by Prometheus.
Access Grafana in your browser at:
👉 http://localhost:3000

(Default credentials: admin / admin)


### ✅ After Installation

   * 1. Once all components are set up:

   * 2. Start Kafka (Zookeeper + Kafka brokers).

   * 3. Start Spark Structured Streaming job.

   * 4. Run Prometheus to collect metrics.

   * 5. Open Grafana to monitor the streaming job in real time.

## 🏗️ Architecture

Our real-time e-commerce attribution pipeline is built using Apache Spark Structured Streaming and Apache Kafka, with integrated monitoring via Prometheus and Grafana.
The data flow from ingestion to monitoring follows the steps below (from left to right):

### 🛍️ Application Layer

   * 1.The e-commerce website continuously generates two types of events:

       **Click Events**  – when a user views or clicks on a product.

      **Checkout Events** – when a user purchases a product.

   * 2.These events are published to corresponding Kafka topics in real time.

### 📩 Message Queue (Kafka)

   * Kafka acts as the data backbone of the pipeline.

   * It buffers both click and checkout events in separate topics (e.g., clicks and checkouts) to ensure reliable and scalable ingestion.

   * Spark Structured Streaming consumes this data in near real time.

### ⚡ Stream Processing (Apache Spark Structured Streaming)

   **Reading Streams**:

      * Spark reads both the clicks and checkouts Kafka topics as streaming DataFrames.

   **State Management**:

      * The click stream is maintained in stateful storage (within Spark’s state store).

      * Only clicks from the last one hour are retained, and for each user-product pair, only the earliest click is stored.

   **Data Enrichment**:

      * The checkout stream is enriched with user details (e.g., user name) by querying a PostgreSQL user table.

   **Attribution Logic (First Click Attribution)**:

      * The enriched checkout stream is left joined with the click state data to identify whether a checkout can be attributed to a prior click made by the same user within the last hour.

   **Output Sink**:

      * The final enriched and attributed checkout records are written back to a PostgreSQL sink table for downstream analytics or reporting.

## 📊 Monitoring & Alerting

   * **Spark metrics** (such as processing time, batch duration, and throughput) are exposed via its metrics system.

   * **Prometheus** scrapes these metrics from Spark’s endpoint.

   * **Grafana** visualizes the metrics using real-time dashboards, helping monitor performance and detect bottlenecks.

![Architecture](./assets/images/arch_diagram.png)

## 🪶 Workflow Orchestration (Apache Airflow)

   All the components in this streaming pipeline — from starting Kafka services to running Spark jobs and monitoring performance — are automated and orchestrated using Apache Airflow.

### 🎯 Purpose

   Airflow ensures that the entire workflow runs in the correct sequence, with proper dependency management, retries, and logging. This allows the pipeline to be:

   * Fully automated

   * Easily monitored

   * Fault-tolerant and restartable
   ![Orchestration](./assets/images/Airflow_diagram.png)
   ![Orchestration](./assets/images/dag_screenshot.png)