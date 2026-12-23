# Real-Time Creator Intelligence Platform

A local streaming data engineering project that turns live Twitch audience feedback into operational signals, historical analytics and recommendations for creators. The pipeline detects changes in questions, reactions and technical reports, then shows the evidence behind each recommendation.

[Results](#project-at-a-glance) · [Architecture](#architecture) · [Creator analytics](#creator-analytics) · [Run locally](#run-locally) · [Documentation](#documentation)

## Project at a Glance

The recorded demonstration ran on a single Windows 11 laptop from **19 to 21 December 2026**, spanning **47 h 17 min** between observation bounds.

| Metric | Recorded result |
|---|---:|
| Chat messages in finalized aggregates | 2,464,196 |
| Creators with recorded data | 55 |
| Classified messages | 1,762,491 (71.52%) |
| Finalized chat / audience windows | 25,855 / 28,430 |
| Detected anomaly records | 12,454 |
| Completed insights | 6,398 |
| Action recommendation windows / grouped episodes | 1,474 / 1,128 |
| Highlight candidates | 94 |
| Pending / failed work items at the final snapshot | 0 / 0 |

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

Kafka 4.2.2 runs in single-node KRaft mode. Spark 4.0.4 uses event time, minute windows and persistent checkpoints. MongoDB 8.0.40 serves aggregates to Streamlit and the Python insight worker. Sentence Transformers and scikit-learn perform local NLP. Docker Compose manages the service containers, while Prometheus and Grafana expose operational metrics.

## Creator Analytics

- **Audience and lifecycle.** Review viewer trends, observed categories and offline transitions. The lifecycle view shows the evidence behind a likely planned ending or unexpected interruption.
- **Technical feedback.** One minute contained 32 audio reports and five observed minutes contained 49. Audio report share reached 8.6% against a 0.0% baseline. The recommendation was to check microphone input, routing and playback. [Technical recommendation](docs/assets/streamlit/08_technical_insight.png)
- **Highlights.** In one four-minute candidate segment, the highest-ratio minute had 710 messages, 8.2× its baseline volume and an 88.7% reaction share. The segment was flagged for review in the recording. [Historical highlight view](docs/assets/streamlit/07_highlight_moments.png)
- **Local AI.** Qwen3 selected a brief recap when question share rose from a 3.6% baseline to 43.6%. Share was 4.1% in the subsequent observation. The system observes the change and leaves its cause unverified. [Local LLM recommendation](docs/assets/streamlit/09_llm_recommendation.png)

## Performance and Validation

| Measurement | Result | Scope |
|---|---:|---|
| Peak sampled five-minute chat arrival rate | 41.93 messages/s | Recorded Twitch run |
| Peak sampled Spark chat processing rate | 170.34 rows/s | Recorded Twitch run |
| Maximum sampled chat microbatch duration | 4.222 s | Recorded Twitch run, five-second trigger |
| CPU classifier throughput at batch size 32 | 685.49 messages/s, 5.03× batch size 1 | Isolated development benchmark |
| Kafka/Spark backlog processing | 1,173.7 messages/s | Controlled synthetic benchmark |

The throughput plot shows separate Spark queries over the recorded run. The DLQ query also reads the input topics. [Spark throughput plot](docs/assets/grafana/04_spark_processing_throughput.png)

The final local checks passed **1,080 unit tests**, Ruff lint and formatting, and `pip check`. The [recorded CI run for `fbb9c48`](https://github.com/JakLit00/realtime-creator-intelligence-platform/actions/runs/50554256169) passed on Python 3.12 and 3.13 before the final local corrections. [Benchmark and validation details](docs/development-notes.md#validation-and-benchmarks)

## Project Purpose and Data Handling

This project was developed exclusively for educational and portfolio purposes as a non-commercial demonstration of real-time data engineering and local AI capabilities.

It uses official Twitch APIs and follows a Privacy by Design approach. Raw chat messages and viewer usernames are not persisted. Creator identities are pseudonymized in presentation materials.

The project is not intended for commercial deployment, marketing analytics, individual viewer profiling, or permanent chat archiving. Collected runtime data is intended to be deleted following project completion.

Publishing recorded examples depends on the applicable source permissions. Precise dates and categories can make pseudonymized observations identifiable.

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
