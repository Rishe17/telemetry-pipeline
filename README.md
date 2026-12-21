# CanSat Telemetry Pipeline (`telemetry-pipeline`)

A distributed hot/cold streaming telemetry lakehouse for pico-satellite and sounding-rocket flight data built with **Redpanda**, **TimescaleDB**, **MinIO (Snappy Parquet)**, **DuckDB**, and **Grafana**.

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![TimescaleDB](https://img.shields.io/badge/TimescaleDB-PG16-FDB515?logo=postgresql&logoColor=black)
![Redpanda](https://img.shields.io/badge/Redpanda-v23.3-E21B23?logo=apachekafka&logoColor=white)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

- **Architecture & Schema Docs (GitHub Pages):** https://rishe17.github.io/telemetry-pipeline/

---

## Problem & Approach

CanSat ground stations often dump raw serial logs into flat CSV files, making live anomaly inspection and cross-mission post-flight queries slow and fragile. This pipeline decouples ingestion from storage behind a Kafka-compatible broker (**Redpanda**) so a single stream worker can simultaneously write live rows into **TimescaleDB** hypertables (hot path for Grafana) and flush batched **Snappy Parquet** chunks to **MinIO S3** (cold path for **DuckDB** OLAP analytics).

---

## System Architecture

```mermaid
flowchart LR
    subgraph Ingest["Ingestion Daemon (ingestion/daemon.py)"]
        SIM["Flight Simulator (--mode sim)"]
        CSV["CSV Scenario Replay (--mode replay)"]
        SER["LoRa Hardware Serial (--mode serial)"]
        WS["FastAPI WS Bridge (--mode bridge)"]
    end

    SIM & CSV & SER & WS --> PARSE["TelemetryPacket Schema\n(Pydantic + CRC16)"]
    PARSE --> RP["Redpanda Broker\n(Kafka @ :19092 / :9092)\nTopic: cansat.telemetry.raw"]
    RP --> SW["Stream Worker\n(stream_worker.py)\nFlightStateEstimator + Anomaly Trap"]

    SW -->|Hot Path| TS["TimescaleDB PG16 (:5432)\nraw_telemetry · flight_events\ntelemetry_1s_summary (1s agg)"]
    TS --> GF["Grafana Cockpit (:3000)\n7-Panel Pre-Provisioned HUD"]

    SW -->|"Cold Path (50 pkts / 5s)"| MN["MinIO S3 (:9000 / :9001)\nSnappy Parquet Chunks"]
    MN --> DB["DuckDB OLAP\n(post_flight_analytics.py)"]
```

---

## Key Engineering Highlights

- **Multi-Source Ingestion (`ingestion/daemon.py`):** Four CLI modes (`sim`, `replay`, `serial`, `bridge`) validated through a unified Pydantic `TelemetryPacket` contract with CRC16 checksum verification (`ingestion/packet_parser.py`).
- **Dual Hot/Cold Stream Worker (`stream_processing/stream_worker.py`):** Computes rolling vertical velocity and flight-stage transitions via `FlightStateEstimator`, logs trajectory and AI anomaly events (deduplicated per 2s window), commits hot rows to TimescaleDB, and buffers cold Snappy Parquet chunks flushed every 50 packets or 5 seconds to MinIO.
- **Time-Series Schema (`storage/timescaledb/01_init_hypertable.sql`):** Defines `raw_telemetry` and `flight_events` hypertables (1-hour chunks), mission/stage/packet indexes, idempotent `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` migrations, and a 1-second continuous aggregate view (`telemetry_1s_summary`).
- **Zero-ETL Cold-Path Analytics (`analytics/post_flight_analytics.py`):** Configures DuckDB `httpfs` to run SQL aggregations (apogee, packet count, stage distribution, anomaly summary) directly over MinIO S3 Parquet files, with `--mission-id` filtering and `--json` output.

---

## Tech Stack

| Layer | Technologies (`requirements.txt` / `docker-compose.yml`) |
| :--- | :--- |
| **Ingestion & Validation** | Python 3.11+, Pydantic, `pyserial`, `kafka-python-ng` |
| **Message Broker** | Redpanda `v23.3.10` (Kafka protocol) |
| **Hot Storage & Viz** | TimescaleDB (`pg16`), `psycopg[binary]`, Grafana (provisioned dashboards) |
| **Cold Lakehouse & OLAP** | MinIO (S3 API), pandas, PyArrow (Snappy Parquet), DuckDB (`httpfs`) |
| **Testing** | pytest (`tests/test_integration.py`) |

---

## Quickstart

```bash
# 1. Start Redpanda, TimescaleDB, MinIO, and Grafana
docker compose up -d

# 2. Install Python dependencies
pip install -r requirements.txt

# 3. Run unit tests (packet schema, CRC16, flight state estimator)
pytest tests/test_integration.py -v

# 4. Start the stream worker
python stream_processing/stream_worker.py

# 5. In a second terminal, ingest telemetry (choose one mode)
python ingestion/daemon.py --mode sim --rate 10.0
# python ingestion/daemon.py --mode replay --scenario 01_nominal_sounding_flight --rate 10.0
# python ingestion/daemon.py --mode serial --port COM4 --baud 9600
# python ingestion/daemon.py --mode bridge --ws ws://127.0.0.1:8000/ws/serial

# 6. Query cold-path Parquet archives with DuckDB
python analytics/post_flight_analytics.py --mission-id MISSION_SIM_01 --json
```

On Windows, `START_INTEGRATED_MISSION_CONTROL.bat` brings up the stack automatically.

### Local Service Ports

| Service | Port / URL | Purpose |
| :--- | :--- | :--- |
| **Grafana** | `http://localhost:3000` | Pre-provisioned CanSat telemetry dashboard |
| **Redpanda** | `localhost:19092` (host) / `9092` (internal) | Kafka topic `cansat.telemetry.raw` |
| **TimescaleDB** | `localhost:5432/telemetry_db` | Hot-path hypertables & 1s continuous aggregates |
| **MinIO Console / S3** | `http://localhost:9001` / `:9000` | Parquet bucket `cansat-telemetry-lake` |

---

## Project Structure

```text
telemetry-pipeline/
├── docker-compose.yml                # Redpanda, TimescaleDB, MinIO, Grafana stack
├── ingestion/
│   ├── daemon.py                     # CLI producer (sim, replay, serial, bridge)
│   └── packet_parser.py              # Pydantic TelemetryPacket schema & CRC16
├── stream_processing/
│   ├── algorithms.py                 # Rolling FlightStateEstimator (apogee/parachute)
│   └── stream_worker.py              # Kafka consumer -> TimescaleDB + MinIO Parquet
├── storage/timescaledb/
│   └── 01_init_hypertable.sql        # Hypertables, indexes & 1s continuous aggregate
├── analytics/
│   └── post_flight_analytics.py      # DuckDB S3/Parquet OLAP CLI
├── dashboards/grafana/               # Provisioned datasource & dashboard JSON
└── tests/test_integration.py         # Parser, CRC16 & state estimator tests
```

## License

MIT — see [LICENSE](LICENSE).
