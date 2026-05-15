# Kafka Streams Fraud Detection System

This project is a real-time fraud detection pipeline built over Apache Kafka. It demonstrates stream processing, stream-table joins, stateful windowed aggregations, and interactive queries. 

As per project constraints, the stream processing logic is implemented using a custom **Python replica** of Kafka Streams, utilizing the `confluent-kafka` library for consumption/production and FastAPI for state exposure.

## Project Overview
The pipeline detects two types of fraud:
1. **Known Fraudster**: Immediate stream-table join checking incoming transactions against a KTable of previously identified fraudulent cards.
2. **Windowed Fraud**: Stateful 10-minute tumbling window aggregation. If a single card makes 5 or more transactions across 3 or more distinct merchants within a 10-minute period, a fraud alert is triggered.

## Folder Structure
```
.
├── docker-compose.yml       # Infrastructure orchestration
├── .env.example             # Environment variable templates
├── architecture.md          # Architecture diagram and flow details
├── DECISIONS.md             # Analysis of Exactly-Once Semantics and late events
├── BENCHMARK.md             # Performance benchmarking results
├── schemas/
│   └── transaction_event.avsc # Avro schema for transactions
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py          # Generates synthetic load and seeds data
└── fraud-detector/
    ├── Dockerfile
    ├── requirements.txt
    └── detector.py          # Stream processor & API server
```

## Prerequisites
- Docker and Docker Compose
- Command-line tools: `curl`

## Setup & Running

1. **Clone the repository and copy the environment file**:
   ```bash
   cp .env.example .env
   ```
2. **Start the environment**:
   ```bash
   docker-compose up --build -d
   ```
   This will boot Zookeeper, Kafka, Schema Registry, auto-create the topics, and start the Producer and Fraud Detector. Note: it takes about ~20 seconds for the entire Kafka ecosystem to become healthy and for the producer to begin emitting data.

3. **Verify Containers**:
   ```bash
   docker ps
   ```

## Verification Scenarios

### 1. Verify Kafka Topics
Ensure the auto-init job correctly created the topics:
```bash
docker exec -it $(docker ps -qf "name=kafka") kafka-topics --bootstrap-server localhost:9092 --list
```
Verify the `known-fraudsters` topic has the `compact` cleanup policy:
```bash
docker exec -it $(docker ps -qf "name=kafka") kafka-topics --bootstrap-server localhost:9092 --describe --topic known-fraudsters
```

### 2. Verify Known-Fraudsters Compacted Data
The producer seeds 2 known fraudsters on startup. You can view them by consuming from the beginning:
```bash
docker exec -it $(docker ps -qf "name=kafka") kafka-console-consumer --bootstrap-server localhost:9092 --topic known-fraudsters --from-beginning --property print.key=true --property key.separator=":" --timeout-ms 5000
```

### 3. Consume Fraud Alerts (Known & Windowed)
The producer continuously injects a known fraudster transaction (`card-id-fraud-1`) and a sequence of windowed-fraud transactions (`card-id-test-window`).
Watch the alerts topic:
```bash
docker exec -it $(docker ps -qf "name=kafka") kafka-console-consumer --bootstrap-server localhost:9092 --topic fraud-alerts
```

### 4. Query Card State API (Interactive Queries)
The fraud detector runs a FastAPI server on port 8000. You can query the current transaction state of a card.
For a normal card (this API requires the card to have recent activity):
```bash
# Mac/Linux
curl -X GET http://localhost:8000/card-state/card-id-test-window

# Windows PowerShell
Invoke-RestMethod -Uri "http://localhost:8000/card-state/card-id-test-window"
```
Negative test (Unknown card returns 404):
```bash
curl -i -X GET http://localhost:8000/card-state/card-unknown-123
```

## Troubleshooting
- **Containers exit immediately**: Ensure Docker has enough memory allocated (at least 4GB recommended for the Confluent stack).
- **Producer / Detector crashing**: They depend on Kafka and Schema Registry being healthy. `docker-compose logs -f transaction-producer` will show if they are waiting for connection. The script has built-in `time.sleep` to wait for brokers.
- **No data on fraud-alerts**: Wait at least 1-2 minutes for the producer loop to hit the synthetic fraud injection counters.
