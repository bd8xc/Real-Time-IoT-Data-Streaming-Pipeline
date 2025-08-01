# Real-Time IoT Data Streaming Pipeline

This project demonstrates a real-time data streaming pipeline for ingesting, processing, and analyzing simulated IoT sensor data. The architecture utilizes a modern, containerized stack with Apache Kafka, Apache Flink, and PostgreSQL, all orchestrated by Docker Compose. A lightweight Streamlit dashboard is included to provide real-time monitoring of key metrics without the complexity of a full-scale monitoring stack.

## Table of Contents

1. Architecture
2. Prerequisites
3. File Structure
4. Getting Started
5. Running the Applications
6. Monitoring Dashboard
7. Project Highlights
8. License

## Architecture

The pipeline consists of the following components:

- **Kafka:** Acts as a high-throughput messaging bus for ingesting raw sensor data from a producer and storing filtered alerts.
- **Flink:** A powerful stream processing engine that consumes data from Kafka, performs real-time transformations and filtering, and sinks data to a database and another Kafka topic.
- **PostgreSQL:** A relational database used for persisting the raw sensor data for long-term storage and analysis.
- **Docker Compose:** Orchestrates all services, making it easy to set up and run the entire distributed system with a single command.
- **Streamlit:** A lightweight Python web application that serves as a real-time dashboard for monitoring key metrics across the pipeline.

## Prerequisites

To run this project, you need to have the following installed on your machine:

- Docker Desktop (includes Docker Engine and Docker Compose)
- Python 3.10+
- pip (Python package installer)

## File Structure

The project directory has the following structure:

```
.
├── disk_monitor.py             # Streamlit dashboard application
├── docker-compose.yml          # Docker Compose file to orchestrate services
├── .gitignore                  # Git ignore file to exclude unnecessary files
├── LICENSE                     # Project license file
└── pyflink                     # Flink application source code and configuration
    ├── .python-version         # Python version file
    ├── Dockerfile              # Dockerfile to build the Flink images
    ├── download_libs.sh        # Script to download necessary JARs for Flink
    ├── poetry.lock             # Poetry dependency lock file
    ├── pyproject.toml          # Poetry project file
    ├── requirements.txt        # Flink Python dependencies
    └── usr_jobs                # Flink and Kafka Python jobs
        ├── kafka_consumer.py   # Flink consumer that prints alerts to the console
        ├── kafka_producer.py   # High-throughput Kafka producer with dynamic scaling
        └── postgres_sink.py    # Flink job that sinks to Kafka and PostgreSQL
```

## Getting Started

Follow these steps to set up and run the entire pipeline from scratch.

### 1. Initial Setup & Build

1. Clone this repository to your local machine.
2. Navigate to the project's root directory in your terminal.
3. Run the `docker compose build` command to build the necessary Docker images:

```bash
docker compose build
```

### 2. Launching Services

Run the following command to start all services defined in the `docker-compose.yml` file:

```bash
docker compose up
```

Keep this terminal window open to monitor logs from all services.

### 3. Initializing Topics and Tables

Once services are up, open a **new terminal** and run:

```bash
# Create Kafka topics for raw data and alerts
docker compose exec kafka kafka-topics --create --topic sensors --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker compose exec kafka kafka-topics --create --topic alerts --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Create the PostgreSQL table for raw sensor data
docker compose exec postgres psql -U flinkuser -d flinkdb -c "CREATE TABLE raw_sensors_data (message_id VARCHAR(255) PRIMARY KEY, sensor_id INT NOT NULL, message TEXT NOT NULL, timestamp TIMESTAMPTZ NOT NULL);"
```

## Running the Applications

Open **new terminal windows** for each of the following applications.

### 1. Run the Streamlit Dashboard

Launch the dashboard first:

```bash
streamlit run disk_monitor.py
```

It will open in your browser, showing metrics like Kafka disk usage, topic health, Flink job status, and Docker container resource utilization.

### 2. Run the Kafka Producer

```bash
python pyflink/usr_jobs/kafka_producer.py
```

This script pushes data to the `sensors` topic and dynamically scales partitions.

### 3. Run the Flink Jobs

```bash
# Flink job to process data and sink to Postgres and the alerts topic
docker compose exec flink-jobmanager flink run -py /opt/flink/usr_jobs/postgres_sink.py

# Flink job to consume alerts and print to console
docker compose exec flink-jobmanager flink run -py /opt/flink/usr_jobs/kafka_consumer.py
```

## Verification Commands

Use these commands to inspect pipeline outputs.

### 1. Check Kafka Topic Status and Partitions

```bash
docker compose exec kafka kafka-topics --describe --topic sensors --bootstrap-server localhost:9092
```

### 2. Check for Alert Data

```bash
docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic alerts --from-beginning
```

### 3. Check PostgreSQL Data

```bash
docker compose exec postgres psql -U flinkuser -d flinkdb
```

(Password: `flinkpassword`. Use `SELECT * FROM raw_sensors_data;` to view data. Use `\q` to exit.)

## Project Highlights

- **Real-Time Data Processing:** Fully functional real-time pipeline using Kafka and Flink.
- **Containerized Architecture:** Services run in isolated Docker containers.
- **Dynamic Scaling:** Kafka producer automatically increases partitions under load.
- **High-Volume Stress Testing:** Designed for large message volumes to test resilience.
- **Ad-Hoc Monitoring:** Streamlit dashboard visualizes system metrics without added monitoring complexity.

## License

This project is licensed under the MIT License. See the `LICENSE` file for details.

---

Let me know if you'd like a shorter version for GitHub or help converting this into a presentation.
