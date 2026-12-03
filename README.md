# IoT Water Quality Monitoring System (3-Node Architecture)

An integrated multi-node IoT water quality monitoring and telemetry synchronization pipeline built with Python, SQLite, and ThingsBoard Cloud.

## System Overview
* **Multi-Node Telemetry (`simulator.py` & `main.py`):** Simulates and ingests real-time water quality parameters (pH, turbidity, temperature, dissolved oxygen/TDS) across three sensor nodes.
* **Local Persistence (`database.py`):** Stores sensor readings locally in SQLite for fault-tolerant buffering and offline data retention.
* **Cloud Integration (`config.py`):** Decouples ThingsBoard device access tokens via environment variables (`python-dotenv`) and publishes telemetry over MQTT/HTTP.
* **Verification & Analysis (`verify_sync.py` & `analyze_metrics.py`):** Validates local-to-cloud synchronization integrity and computes latency, throughput, and water quality metrics for evaluation.

## Repository Structure
* `main.py` — Primary orchestrator for data collection, local storage, and cloud transmission.
* `simulator.py` — Generates synthetic multi-node water quality sensor streams.
* `database.py` — SQLite schema initialization and read/write operations.
* `config.py` — Environment variable loader and ThingsBoard endpoint configuration.
* `verify_sync.py` — Verifies synchronization parity between local SQLite records and ThingsBoard.
* `analyze_metrics.py` — Performs statistical and performance analysis on collected telemetry.
* `requirements.txt` — Python package dependencies.

## Setup & Installation

1. **Clone the repository:**
   ```bash
   git clone https://github.com/RoojMaharjan/iot-water-quality-monitoring.git
   cd iot-water-quality-monitoring