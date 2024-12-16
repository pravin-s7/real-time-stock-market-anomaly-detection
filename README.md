# Introduction To Big Data: Fraud Control Anomaly Detection

## Project Overview

This project focuses on identifying abnormal stock trading behaviors from historical stock trades. The data is processed in real-time using Apache Kafka and PySpark to detect anomalies based on specific rules. 

### Anomaly Conditions:
- **A1:** The current trade for a particular stock is at a price that deviates from the previous minute's close price by more than 0.5% (either over or under).
- **A2:** The traded volume for a particular stock is more than 2% above the average traded volume over the previous 10 minutes.

## Prerequisites

- **Google Cloud Platform (GCP):** A virtual machine instance running Kafka (e.g., `kafka-2-vm`).
- **Apache Kafka:** For streaming the stock trade data.
- **Apache Spark (PySpark):** For stream processing and anomaly detection.
- **Python 3:** To run the producer script.

## Setup Instructions

### 1. Kafka Server Setup (GCP)
1. SSH into your GCP VM instance where Kafka is installed.
2. Start the Zookeeper server:
   ```bash
   sudo bin/zookeeper-server-start.sh config/zookeeper.properties
   ```
3. Start the Kafka server:
   ```bash
   sudo bin/kafka-server-start.sh config/server.properties
   ```
4. Create the required Kafka topic named `oppe-topic`:
   ```bash
   bin/kafka-topics.sh --create --topic oppe-topic --bootstrap-server localhost:9092
   ```

### 2. Data Producer (`producer.py`)
The producer script reads historical stock data from a GCP Storage bucket (`22f1001797-ibd-bucket`) and publishes it to the Kafka topic in batches.

- To start the producer, run:
  ```bash
  python3 producer.py
  ```
  *Note: The producer sends data every 10 seconds to simulate a real-time stream.*

### 3. Data Consumer (`consumer.py`)
The consumer script uses PySpark to read the streamed data from the `oppe-topic`, applies window functions to calculate price and volume deviations, and identifies records that match the anomaly conditions.

- To start the consumer, run the following `spark-submit` command (ensure you include the Kafka package):
  ```bash
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 consumer.py
  ```

### 4. Viewing Results
As the producer streams data, the consumer will output any detected anomalies directly to the console in real-time. 

## Cleanup
Remember to shut down your GCP VM instance after completing your analysis to avoid unnecessary billing charges.
