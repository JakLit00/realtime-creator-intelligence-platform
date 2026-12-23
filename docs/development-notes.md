# Development Notes

## Technical Architecture

The demonstration ran on a Windows 11 laptop with 32 GB RAM, Docker Desktop and an RTX 5070 Laptop GPU with 8 GB VRAM. Docker Compose runs Kafka, MongoDB, the gateway, Spark and observability services. The scheduled detection and generation loops, Streamlit and Ollama run on the host. The local deployment uses a single Kafka broker, one MongoDB server and Spark `local[4]`.

| Path | Responsibility |
|---|---|
| [contracts/](../contracts/) | Versioned JSON Schemas for chat, audience, source health, DLQ and emote semantics |
| [src/ingestion/](../src/ingestion/) and [src/nlp/](../src/nlp/) | EventSub and Helix, OAuth, discovery, recovery and local classification |
| [src/streaming/](../src/streaming/) and [src/serving/](../src/serving/) | Kafka decoding, Spark state, MongoDB writes and serving schema |
| [src/insights/](../src/insights/) and [src/dashboard/](../src/dashboard/) | Anomaly detection, persisted work, local inference and analytical views |
| [infrastructure/](../infrastructure/) and [tests/](../tests/) | Compose build support, bootstrap, runtime scripts, benchmarks and checks |

The gateway keeps raw chat transiently and publishes structured intent, topic and farewell signals with HMAC-derived message identifiers. The MiniLM encoder runs on CPU from a pinned, offline model cache and uses safetensors. The emote registry combines Twitch evidence with 7TV enrichment, which uses Twitch channel IDs for channel lookups. MongoDB can supply a local emote semantics cache.

| Kafka input or output | Partitions | Topic retention |
|---|---:|---:|
| Chat signals | 6 | 6 h |
| Stream snapshots | 3 | 24 h |
| Source health | 1 | 24 h |
| Dead-letter records | 1 | 24 h |

Four Spark 4.0.4 queries handle chat, audience, source health and dead letters. Chat and audience deduplicate within a two-minute event-time watermark and aggregate one-minute windows. The normal trigger is five seconds. Each query has its own checkpoint and the sources cap offsets per trigger. Spark writes rejected Kafka records to the DLQ as error codes and Kafka coordinates without copying payloads. Gateway validation and publication failures are observable through service errors and metrics.

MongoDB stores `chat_windows`, `audience_windows`, `source_health_gaps`, `detected_anomalies`, `insight_work_items`, `generated_insights` and optional `emote_semantics`. Indexed identities and upserts support batch retries. Admin, application writer, reader and monitoring identities have distinct roles. Spark and the insight worker share the application writer.

The worker processes finalized windows independently of ingestion. It evaluates gaps already in MongoDB when it reads the current window and its historical baseline. Later source-health writes do not invalidate terminal decisions automatically. The local model only selects from allowed actions. Schema and evidence checks gate its output before persistence.

## Failure Recovery and Data Retention

The gateway records `PLANNED_SHUTDOWN` when an operator stop signal initiates shutdown. Internal failure stops are classified as `UNPLANNED_SHUTDOWN` when a healthy worker can publish a gap opening at shutdown. A worker already in a source-specific gap keeps that reason. Hard process termination, broker failure and incomplete queue draining can prevent the final gap event from reaching Kafka. Recovery closes persisted open gaps when the source resumes. EventSub does not replay notifications missed during a disconnected session.

Managed shutdown stops ingestion, drains the available Kafka backlog with Spark, then stops the host worker and supporting services. The next session reuses Kafka data, MongoDB history, the creator registry and Spark checkpoints. Event-time progress is needed to finalize the newest windows. Kafka expiry can make a checkpointed offset unavailable, at which point the query fails on data loss.

Kafka expires topic records on the schedules listed above. MongoDB aggregates, local source mappings and runtime copies have independent lifecycles. The normal stop command preserves state for the next session. Once the project is complete, the data-handling plan calls for a separate cleanup of retained aggregates, source mappings and other data-bearing runtime copies, including exports and backups.

## Installation and Setup

<details>
<summary>Installation and Setup</summary>

### 1. Prepare the host

Install Git, Python 3.13, Docker Desktop in Linux container mode and Ollama. Use PowerShell and run the setup commands from the cloned repository. The host must have enough resources to run the selected model.

```powershell
git clone https://github.com/JakLit00/realtime-creator-intelligence-platform.git
Set-Location realtime-creator-intelligence-platform
py -3.13 -m venv .venv
$python = ".\.venv\Scripts\python.exe"
& $python -m pip install torch==2.14.1+cpu --index-url https://download.pytorch.org/whl/cpu
& $python -m pip install -r requirements.txt -r requirements-dev.txt -r requirements-ml.txt -r requirements-dashboard.txt
& $python -m pip check
```

Create local `secrets/` files named `mongo_admin.txt`, `mongo_writer.txt`, `mongo_reader.txt`, `mongo_monitor.txt` and `grafana_admin.txt` with independent passwords. Use plain text without a byte-order mark. Write the Twitch application client ID to `secrets/twitch_client_id.txt` as ASCII. For `secrets/chat_hmac.key`, generate and store exactly 32 random **binary** bytes. Keep the same key across sessions.

Create a local `compose.override.yaml` for the host worker, dashboard and MongoDB initialization scripts. Keep the database binding on loopback.

```yaml
services:
  mongodb:
    ports:
      - "127.0.0.1:27017:27017"
```

### 2. Prepare the local models

Set the Hub cache path, download the pinned encoder and run evaluation against the checked-in synthetic dataset. Evaluation writes `artifacts/ml/final_metrics.json`, which the model persistence command uses to create `artifacts/ml/classifier.v1.json`. Compose mounts the classifier and the Hub cache, with the latter at `/app/hf/hub`. Start Ollama locally before pulling Qwen3. [Pinned model snapshot](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/tree/0b6dc4ef7c29dba0d2e99a5db0c855c3102310d8)

```powershell
$env:HF_HUB_CACHE = Join-Path (Get-Location).Path ".cache/huggingface/hub"
& $python -c "from huggingface_hub import snapshot_download; snapshot_download('sentence-transformers/all-MiniLM-L6-v2', revision='0b6dc4ef7c29dba0d2e99a5db0c855c3102310d8', allow_patterns=['*.json', '*.txt', 'model.safetensors'], token=False)"
& $python -m src.nlp.evaluate_final
& $python -m src.nlp.model_persistence
New-Item -ItemType Directory -Force artifacts/runtime | Out-Null
ollama pull qwen3:8b-q4_K_M
```

The emote semantics import is optional. Reproducing the enriched semantics cache requires the matching local enrichment file and the [import module](../src/nlp/import_emote_semantics.py).

### 3. Authorize and initialize services

Register a public Twitch application with `http://localhost:3000` as its redirect. Complete the authorization **before starting Grafana**, which also binds port 3000. The CLI requests `user:read:chat` and creates `secrets/twitch_state/twitch_tokens.json`. For reauthorization, stop collection first. If Grafana is still running, use `docker compose --profile monitoring stop grafana` to free the port. [Twitch app registration](https://dev.twitch.tv/docs/authentication/register-app/)

```powershell
& $python -m src.ingestion.oauth
docker compose up -d --wait kafka mongodb
.\infrastructure\kafka\init-topics.ps1
& $python -m infrastructure.mongodb.init_serving
& $python -m infrastructure.mongodb.init_insights
& $python -m infrastructure.mongodb.init_monitoring
```

MongoDB creates application users on first initialization of a fresh volume. Complete topic, collection and role initialization before the managed start. Final verification covered the model setup and Compose configuration. Full clean-clone bootstrap and a new end-to-end Twitch run were outside that scope.

</details>

## Daily Use

<details>
<summary>Daily Use</summary>

From an initialized clone, start and stop collection with PowerShell.

```powershell
.\infrastructure\runtime\start.ps1
# When collection is complete:
.\infrastructure\runtime\stop.ps1
```

The managed start builds the local images, starts supporting services, drains Kafka, then starts Spark, the AI worker, Streamlit and ingestion. Access [Streamlit](http://127.0.0.1:8501), [Grafana](http://127.0.0.1:3000) or [Prometheus](http://127.0.0.1:9090) on the host.

For historical inspection with collection stopped, start only the required services. Use an explicit UTC range. Stop the standalone dashboard before the next managed start.

```powershell
docker compose --profile monitoring up -d --wait mongodb prometheus grafana
.\.venv\Scripts\python.exe -m streamlit run src/dashboard/app.py --server.address 127.0.0.1 --server.port 8501
```

</details>

## Monitoring

Prometheus scrapes application metrics and exporters every 15 seconds with seven days of retention subject to a 1 GB limit. Six Grafana dashboards cover system health, Kafka, ingestion and NLP, Spark, MongoDB and AI. A scrape-up sample indicates that the target metrics endpoint responded.

| Area | Historical views |
|---|---|
| Ingestion and Kafka | [Chat arrival](assets/grafana/01_ingestion_throughput.png), [Kafka delivery](assets/grafana/02_kafka_delivery_rate.png), [NLP batch latency](assets/grafana/03_nlp_batch_latency.png) |
| Spark | [Throughput](assets/grafana/04_spark_processing_throughput.png), [offset lag](assets/grafana/05_kafka_offset_lag.png), [microbatch duration](assets/grafana/06_spark_microbatch_duration.png) |
| AI and system | [Routing](assets/grafana/07_ai_decision_routing.png), [LLM latency](assets/grafana/08_llm_inference_latency.png), [GPU memory](assets/grafana/09_gpu_memory_usage.png), [service scrapes](assets/grafana/10_service_availability.png), [PromQL decision example](assets/prometheus/01_ai_decision_promql.png) |

## Validation and Benchmarks

Final local validation passed **1,080 unit tests**, Ruff lint and formatting, and `pip check`. The [CI run for `d16c531`](https://github.com/JakLit00/realtime-creator-intelligence-platform/actions/runs/51209233290) passed on Ubuntu with Python 3.12 and 3.13. Integration checks use separate infrastructure and were outside this validation cycle.

An isolated setup check loaded the pinned encoder from a copy of the model cache and generated the classifier JSON with output parity for both heads. A separate comparison with historical hybrid examples matched seven of ten original labels. The other three originally expected abstention. Under the current rule, a recognized emote with no remaining text is classified as a reaction. The unit results above include the regression tests for the current classifier.

| Evidence | Observed result and measurement boundary |
|---|---|
| Recorded Twitch run, 19–21 December 2026 | 2,464,196 messages in finalized chat windows. The 6,398 completed insights included 5,795 rule decisions and 603 local LLM decisions. |
| Recorded Prometheus samples | Peak five-minute chat arrival rate 41.93 messages/s, peak sampled Spark chat processing 170.34 rows/s, maximum sampled chat trigger 4.222 s. Zero reported offset lag at 2,837 points per query describes sampled Spark progress. |
| Isolated CPU NLP batching | 3,200 repeated validation examples per batch size. Batch 32 reached 685.49 messages/s versus 136.15 at batch 1, with prediction parity and a 71.58 ms batch p95. |
| Historical controlled Kafka/Spark load | 30,000 unique messages plus 100 intentional duplicates. Backlog processing took 25.56 s, equivalent to 1,173.7 unique messages/s. Aggregate, DLQ and checkpoint recovery checks passed in that benchmark. |
| Earlier NLP model evaluation | On the 140-example validation split, TF-IDF and MiniLM reached macro F1 of 0.7572 and 0.8362. An earlier hybrid model reached macro F1 of 0.8423 and 90.71% coverage on the separate 140-example test split. Both splits are synthetic. |

DLQ and serving query rates overlap because each reads Kafka independently. Benchmark rates characterize their measured paths and inputs. The project did not measure maximum sustained end-to-end throughput or live classification accuracy.
