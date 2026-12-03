# Kat - Network Monitoring and Kafka Pipeline

This folder contains Kat's contributions to the Distributed Network Monitoring project.

## Folder Structure

### dataset
- generate_dataset.py: Generates 150,000 network monitoring records.
- network_metrics.csv: Generated network metrics dataset.

### kafka_pipeline
- producer.py: Publishes network metrics to an Apache Kafka topic.
- consumer.py: Consumes Kafka messages and records processing results.

### results
- kafka_consumed.csv: Contains consumed Kafka records.
- kafka_summary.txt: Contains Kafka processing statistics.

### Database
- metrics.sqlite3: SQLite database.

## Technologies
- Python
- Apache Kafka
- SQLite
- CSV
- Lamport Logical Clocks
