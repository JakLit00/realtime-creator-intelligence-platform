# Real-Time Creator Intelligence Platform

[![CI](https://img.shields.io/github/actions/workflow/status/JakLit00/realtime-creator-intelligence-platform/ci.yml?branch=main&style=flat&logo=githubactions&logoColor=white&label=CI)](https://github.com/JakLit00/realtime-creator-intelligence-platform/actions/workflows/ci.yml)
[![Python 3.12 and 3.13](https://img.shields.io/badge/Python-3.12%20%2F%203.13-3776AB?style=flat&logo=python&logoColor=white)](.github/workflows/ci.yml)
[![Apache Kafka 4.2.2](https://img.shields.io/badge/Apache%20Kafka-4.2.2-231F20?style=flat&logo=apachekafka&logoColor=white)](compose.yaml)
[![Apache Spark 4.0.4](https://img.shields.io/badge/Apache%20Spark-4.0.4-E25A1C?style=flat&logo=apachespark&logoColor=white)](requirements-streaming.txt)
[![MongoDB 8.0.40](https://img.shields.io/badge/MongoDB-8.0.40-00684A?style=flat&logo=mongodb&logoColor=white)](compose.yaml)
[![Docker 29.9.2](https://img.shields.io/badge/Docker-29.9.2-2496ED?style=flat&logo=docker&logoColor=white)](compose.yaml)
[![Ollama 0.32.5](https://img.shields.io/badge/Ollama-0.32.5-343434?style=flat&logo=ollama&logoColor=white)](docs/development-notes.md#installation-and-setup)
[![Streamlit 1.68.0](https://img.shields.io/badge/Streamlit-1.68.0-FF4B4B?style=flat&logo=streamlit&logoColor=white)](requirements-dashboard.txt)
[![License MIT](https://img.shields.io/badge/License-MIT-blue?style=flat)](LICENSE)

End-to-end real-time data engineering platform for creator intelligence, combining event-driven ingestion, stream processing, local NLP, anomaly detection and LLM-powered recommendations with interactive analytics and operational monitoring.

[Results](#project-at-a-glance) · [Architecture](#architecture) · [Technology stack](#technology-stack) · [Creator analytics](#creator-analytics) · [Run locally](#run-locally) · [Documentation](#documentation)

## Project at a Glance

The recorded demonstration ran on a single Windows 11 laptop from **19 to 21 December 2026**, spanning **47 h 17 min** between observation bounds.

| Metric | Recorded result |
|---|---:|
| Chat messages in finalized aggregates | **2,464,196** |
| Creators observed across the run | **55** |
| Classified messages | 1,762,491 (71.52%) |
| Finalized chat / audience windows | 25,855 / 28,430 |
| Detected anomaly records | 12,454 |
| Completed insights | **6,398** |
| Action recommendation windows / grouped episodes | 1,474 / 1,128 |
| Highlight candidates | 94 |
| Pending / failed work items at the final snapshot | 0 / 0 |
| Unit tests passed in final local validation | **1,080** |

Classification coverage is the share of observed messages assigned an intent. The observation span measures elapsed time between the first and last observation bounds.

![Creator overview showing historical chat activity, audience trend and intent distribution](docs/assets/streamlit/01_overview.png)

## Architecture

```mermaid
flowchart LR
    T["Twitch EventSub and Helix"] --> I["Ingestion gateway"]
    I -->|"Chat in memory"| N["Local NLP"]
    N -->|"Classified signals"| K["Kafka KRaft"]
    I -->|"Snapshots and source health"| K
    K --> S["Spark Structured Streaming"]
    S -->|"Rejected Kafka records, metadata only"| D["Kafka DLQ"]
    S -->|"Idempotent aggregate and gap writes"| M[("MongoDB")]
    M -->|"Historical context and work items"| A["Async insight worker"]
    A -->|"Selected decisions"| L["Ollama / Qwen3 8B"]
    L -->|"Structured response"| A
    A -->|"Persisted anomalies and insights"| M
    M -->|"Read-only queries"| U["Streamlit dashboard"]
    M -.->|"Previous open source gaps"| I
```

Kafka runs in single-node KRaft mode. Spark uses event time, minute windows and persistent checkpoints. The insight worker loads historical context from MongoDB and runs independently of ingestion.

## Technology Stack

| Responsibility | Technologies |
|---|---|
| Ingestion and classification | Python 3.12 and 3.13, Twitch EventSub and Helix, Sentence Transformers (MiniLM), scikit-learn |
| Stream processing and storage | Apache Kafka 4.2.2, Spark Structured Streaming 4.0.4, MongoDB 8.0.40 |
| Recommendations | Python worker, Ollama with Qwen3 8B |
| Analytics and monitoring | Streamlit 1.68.0, Plotly, Prometheus, Grafana |
| Local operation and quality checks | Docker Desktop, Docker Compose, PowerShell, pytest, Ruff, GitHub Actions |

## Creator Analytics

- **Audience and lifecycle.** Put audience changes in context by reviewing viewer trends, category history and offline transitions. Chat activity, farewells and reconnect observations support the distinction between likely planned endings and unexpected interruptions.
- **Technical feedback.** Surface clusters of reports that warrant an audio or connectivity check. One recommendation used 32 audio reports in a minute and 49 across five observed minutes. Audio reports reached 8.6% of chat versus a 0.0% baseline, prompting a suggestion to check microphone input, routing and playback. [Technical recommendation](docs/assets/streamlit/08_technical_insight.png)
- **Highlights.** Locate sections of a recording worth reviewing. One four-minute candidate included a minute with 710 messages, 8.2× its baseline volume and an 88.7% reaction share. [Historical highlight view](docs/assets/streamlit/07_highlight_moments.png)
- **Local AI.** When question share reached 43.6% against a 3.6% baseline, Qwen3 selected a brief recap as the suggested response. The follow-up recorded a 4.1% question share and leaves the cause of the change open. [Local LLM recommendation](docs/assets/streamlit/09_llm_recommendation.png)

## Performance and Validation

| Measurement | Result | Scope |
|---|---:|---|
| Peak sampled five-minute chat arrival rate | 41.93 messages/s | Recorded Twitch run |
| Peak sampled Spark chat processing rate | 170.34 rows/s | Recorded Twitch run |
| Maximum sampled chat microbatch duration | 4.222 s | Recorded Twitch run, five-second trigger |
| CPU classifier throughput at batch size 32 | 685.49 messages/s, 5.03× batch size 1 | Isolated development benchmark |
| Kafka/Spark backlog processing | 1,173.7 messages/s | Controlled synthetic benchmark |

The throughput plot shows separate Spark queries over the recorded run. The DLQ query also reads the input topics. [Spark throughput plot](docs/assets/grafana/04_spark_processing_throughput.png)

The [CI run for `d16c531`](https://github.com/JakLit00/realtime-creator-intelligence-platform/actions/runs/51209233290) passed on Python 3.12 and 3.13. Local checks also passed Ruff lint, formatting and `pip check`. [Benchmark and validation details](docs/development-notes.md#validation-and-benchmarks)

## Project Purpose and Data Handling

Developed for educational and portfolio purposes, this project demonstrates real-time data engineering and local AI capabilities. The platform follows Privacy by Design principles through in-memory chat processing, data minimization, limited signal retention, creator pseudonymization and aggregate-level analytics. Raw chat messages and viewer usernames are not persisted. Collected runtime data is scheduled for deletion after project completion.

## Run Locally

<details>
<summary>Installation and Setup</summary>

The setup guide covers Windows prerequisites, isolated Python dependencies, local files, the pinned MiniLM snapshot and service initialization. [Installation and setup guide](docs/development-notes.md#installation-and-setup)

</details>

<details>
<summary>Daily Use</summary>

From a provisioned clone, run `.\infrastructure\runtime\start.ps1` to collect data and `.\infrastructure\runtime\stop.ps1` to stop the session and retain its state. The guide also covers reviewing historical results without starting ingestion. [Daily use guide](docs/development-notes.md#daily-use)

</details>

## Documentation

- [Business logic and dashboard examples](docs/business-logic.md)
- [Development notes, operations and benchmark methods](docs/development-notes.md)

## License

The project's original source code is available under the [MIT License](LICENSE). Third-party libraries, models and datasets retain their respective licenses. Collected source data and third-party presentation material remain subject to their applicable terms.
