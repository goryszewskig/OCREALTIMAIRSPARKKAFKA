# READMEAI.md — Production Hardening Changes

This document describes all changes made to address the high-severity production readiness issues identified in the original codebase.

---

## Summary of Changes

| Issue | Severity | File(s) Changed | Fix Applied |
|-------|----------|-----------------|-------------|
| No API error handling | High | `dags/kafka_streaming_service.py` | Added retry logic with exponential backoff, 10s timeout, HTTP status validation, and proper exception handling |
| Kafka delivery without retry | High | `dags/kafka_streaming_service.py` | Added DLQ (Dead Letter Queue) topic `names_topic_dlq`, `acks=all`, and `retries=3` |
| Manual topic creation required | High | `dags/kafka_streaming_service.py` | Added `ensure_topics_exist()` using Kafka AdminClient — topics auto-provision on startup |
| Hardcoded broker addresses | High | `dags/kafka_streaming_service.py`, `spark_processing.py`, `dags/kafka_stream_dag.py`, `docker-compose.yml` | All broker addresses now sourced from `KAFKA_BOOTSTRAP_SERVERS` env var |
| No authentication/encryption | High | `docker-compose.yml`, `.env.example` | Added SASL/PLAIN auth scaffolding; `KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=false`; `KAFKA_SASL_ENABLED` toggle |
| No Spark worker nodes | High | `docker-compose.yml` | Added `spark_worker_1` container connected to `spark_master:7077` |

---

## Detailed Change Log

### 1. `dags/kafka_streaming_service.py`

**Before:** `requests.get()` with no timeout, no retry, no error handling. Direct `response.json()["results"][0]` access that throws on any API change.

**After:**
- `_build_session()` — creates a `requests.Session` with `urllib3.util.retry.Retry` (3 retries, exponential backoff, status codes 429/5xx)
- `REQUEST_TIMEOUT = 10` — enforced at the HTTP layer
- `retrieve_user_data()` — validates `response.raise_for_status()`, checks `results` is non-empty, wraps everything in try/except
- All config (`KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `KAFKA_DLQ_TOPIC`) now read from `os.environ` with sensible defaults
- `ensure_topics_exist()` — uses `confluent_kafka.admin.AdminClient` to create `names_topic` (3 partitions, rf=1) and `names_topic_dlq` if they don't exist
- `send_to_dlq()` — on any streaming cycle failure, the failed record is enriched with error metadata and sent to the DLQ topic
- Producer configured with `retries=3` and `acks=all` for at-least-once delivery guarantees
- `initiate_stream()` now uses a time-based loop instead of fixed iteration count, allowing configurable duration

### 2. `spark_processing.py`

**Before:** Hardcoded broker string `"kafka_broker_1:19092,kafka_broker_2:19093,kafka_broker_3:19094"` at line 124.

**After:**
- `KAFKA_BROKERS` and `KAFKA_TOPIC` read from environment variables with defaults
- Removed spurious `.option("delimiter", ",")` which was causing malformed parsing
- Added `.option("failOnDataLoss", "false")` for resilience to broker restarts
- Added Spark Streaming metrics and state schema check configs
- Removed cascading `if spark: if df:` checks — let exceptions propagate with proper logging
- `awaitTermination()` now wrapped in try/except for observability

### 3. `docker-compose.yml`

**Before:** Only `spark_master` ran. No SASL config. Broker listener config was static.

**After:**
- Added `spark_worker_1` container with `SPARK_MASTER_URL=spark://spark_master:7077`, sharing the same volume mounts and AWS env vars
- Added `spark_master` port mapping `7077:7077` for worker-to-master communication
- All Kafka brokers now receive `KAFKA_SASL_ENABLED_MECHANISMS`, `KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL`, and `KAFKA_SUPER_USERS` env vars
- `KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND` defaults to `false` in `.env.example`
- `KAFKA_BOOTSTRAP_SERVERS` and `KAFKA_TOPIC` env vars passed into `spark_master`, `spark_worker_1`, and `airflow_webserver` containers

### 4. `dags/kafka_stream_dag.py`

**Before:** `start_date=datetime(2018, 12, 21, 12, 12)` (stale artifact), hardcoded retry delay of 5 seconds.

**After:**
- `start_date` corrected to `datetime(2024, 1, 1, 0, 0)`
- `retry_delay` increased to 30 seconds to allow for API/network flakiness
- DAG default args now inject `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, and `KAFKA_DLQ_TOPIC` into the PythonOperator environment

### 5. `.env.example`

**Before:** `KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=true`, no SASL vars, no Kafka topic/env vars for producer.

**After:** Added:
```
KAFKA_SASL_ENABLED=false
KAFKA_SASL_ENABLED_MECHANISMS=PLAIN
KAFKA_SUPER_USERS=User:admin
KAFKA_ADMIN_USERNAME=admin
KAFKA_ADMIN_PASSWORD=admin_secret
KAFKA_BOOTSTRAP_SERVERS=kafka_broker_1:19092,kafka_broker_2:19093,kafka_broker_3:19094
KAFKA_TOPIC=names_topic
KAFKA_DLQ_TOPIC=names_topic_dlq
PAUSE_INTERVAL=10
STREAMING_DURATION=120
```

### 6. `verify.py`

**Before:** No validation that env vars are set.

**After:** Raises `ValueError` if any AWS env var is missing.

---

## How to Enable SASL Authentication

To enable SASL/PLAIN authentication on the Kafka brokers (disabled by default for backward compatibility):

1. Set in `.env`:
   ```dotenv
   KAFKA_SASL_ENABLED=true
   KAFKA_ADMIN_USERNAME=your_admin_user
   KAFKA_ADMIN_PASSWORD=your_secure_password
   ```

2. Update `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP`:
   ```dotenv
   KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:SASL_PLAINTEXT,EXTERNAL:SASL_PLAINTEXT,DOCKER:SASL_PLAINTEXT
   ```

3. Restart the Kafka brokers. The producer and consumer will need matching `sasl.mechanism` and `security.protocol` settings in their configs.

---

## Architecture After Changes

```
RandomUser API
      ↓
kafka_streaming_service.py (with retries + DLQ)
      ↓
Kafka Cluster (3 brokers) ← auto-provisioned topics
      ↓
Spark Structured Streaming (master + 1 worker)
      ↓
AWS S3 (Parquet) + Checkpointing
      ↑
Airflow DAG (now passes KAFKA_BOOTSTRAP_SERVERS env)
```

---

## Remaining Medium/Low Severity Issues (Not Addressed Here)

| Issue | Severity | Recommendation |
|-------|----------|-----------------|
| No unit/integration tests | Medium | Add `pytest` tests for `transform_user_data`, `encrypt_zip`, schema validation |
| No CI/CD pipeline | Medium | Add GitHub Actions: lint (ruff/black) + test (pytest) + docker build |
| MD5 for zip hashing | Medium | Replace with SHA-256 + salt if zip hashing is for privacy |
| No Spark failure alerting | Medium | Add `spark.streams.addListener()` with webhook/PagerDuty call on query termination |
| No data quality validation | Medium | Add Spark Structured Streaming sink with `foreachBatch` for DQ checks |
| No structured logging | Low | Replace `logging.info()` with JSON structured logs (correlation IDs, trace IDs) |
| `json5` unused import | Low | Remove from `requirements.txt` |
| `df.count()` in verify.py | Low | Replace with `df.limit(1).collect()` to avoid full S3 scan |