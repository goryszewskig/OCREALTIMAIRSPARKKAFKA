# Real-Time Data Streaming Pipeline - Kafka · Spark · Airflow · Docker · AWS S3

An end-to-end real-time data engineering pipeline that ingests data from a live API, streams it through Apache Kafka, processes it with Apache Spark Structured Streaming, and lands it in AWS S3 as queryable Parquet - all orchestrated by Apache Airflow and fully containerized with Docker.

## Architecture

![Architecture](docs/architecture.png)

**Flow:** Apache Airflow triggers a Python script on a schedule. The script pulls random user records from the Random User API and publishes them as JSON to a three-broker Apache Kafka cluster. Apache Spark Structured Streaming consumes the Kafka topic, applies a schema, transforms the data, and writes the result to AWS S3 as Parquet files. Every service runs in its own Docker container.

## Tech Stack

| Component | Role |
|---|---|
| Apache Kafka (3 brokers + Zookeeper) | Distributed message broker / streaming buffer |
| Apache Spark (Structured Streaming) | Stream processing and transformation |
| Apache Airflow | Workflow orchestration / scheduling |
| Docker Compose | Containerization of all services |
| AWS S3 | Durable storage for processed Parquet output |
| Python | Producer logic and pipeline scripting |
| Kafka UI, Schema Registry, Kafka Connect | Supporting Kafka ecosystem tooling |

## Project Structure

```
.
├── dags/
│   ├── kafka_stream_dag.py          # Airflow DAG: schedules the streaming task
│   └── kafka_streaming_service.py   # Producer: fetches API data, publishes to Kafka
├── docs/
│   └── architecture.png             # Architecture diagram
├── output/
│   └── verification_report.txt      # Sample output from verify.py
├── docker-compose.yml               # Defines all services (Kafka, Spark, Airflow, etc.)
├── spark_processing.py              # Spark job: reads Kafka, transforms, writes to S3
├── verify.py                        # Reads Parquet back from S3 to verify the output
├── requirements.txt                 # Python dependencies (installed into Airflow on boot)
├── .env.example                     # Template for environment variables — copy to .env
├── .gitignore
└── README.md
```

## Environment Variables

Copy `.env.example` to `.env` and fill in your values. The file holds all service configuration plus your AWS credentials. The AWS section:

```dotenv
# AWS credentials
AWS_ACCESS_KEY=your_access_key
AWS_SECRET_KEY=your_secret_key
AWS_BUCKET=s3a://your-bucket-name
```

Security: `.env` is listed in `.gitignore` and must never be committed. Only `.env.example` (with placeholder values) is pushed to GitHub.

## Prerequisites

- Docker Desktop installed and running
- An AWS account with an S3 bucket and an IAM access key (S3 write permissions)
- About 5 GB free disk space for Docker images

## Quick Start

**1. Clone and enter the project**
```bash
git clone https://github.com/YashTakte/realtime-streaming-pipeline.git
cd realtime-streaming-pipeline
```

**2. Configure credentials**
```bash
cp .env.example .env
```
Edit `.env` and set your `AWS_ACCESS_KEY`, `AWS_SECRET_KEY`, and `AWS_BUCKET`.

**3. Start all services**
```bash
docker network create docker_streaming
docker compose up -d
```
Wait 2–3 minutes for all containers to initialize. The Airflow container installs its Python dependencies automatically on first boot.

**4. Create the Kafka topic**

Open the Kafka UI at http://localhost:8888, wait for the cluster to show Online with 3 brokers, then go to Topics and Add a Topic:
- Name: `names_topic`
- Partitions: `1`
- Replication factor: `3`

**5. Start the Airflow scheduler** (in its own terminal, keep it open)
```bash
docker compose exec airflow_webserver airflow scheduler
```

**6. Trigger the data stream**

Open Airflow at http://localhost:8080 (login `admin` / `admin`), un-pause `name_stream_dag`, and trigger it. Verify records appear in the Kafka UI under `names_topic` then Messages.

**7. Run the Spark processing job**
```bash
docker compose exec spark_master spark-submit \
  --master local[2] \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /home/spark_processing.py
```
Spark reads from Kafka, transforms the data, and writes Parquet to your S3 bucket's `output/` folder.

**8. (Optional) Verify the output**
```bash
docker compose exec spark_master spark-submit \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /home/verify.py
```
This reads the Parquet back from S3, prints the row count, schema, and sample rows, and saves a report to `output/verification_report.txt`.

## Service Endpoints

| Service | URL |
|---|---|
| Airflow | http://localhost:8080 |
| Kafka UI | http://localhost:8888 |
| Spark Master UI | http://localhost:8085 |
| Schema Registry | http://localhost:8081 |
| Kafka Connect | http://localhost:8083 |
