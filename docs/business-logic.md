# Business Logic

## Purpose and Observation Model

Creators can use the dashboard to review recurring feedback, investigate potential stream problems and find segments worth revisiting. The system classifies observed chat messages and associates aggregate signals with audience and stream activity. Recommendations are informational and stay inside the dashboard.

EventSub provides chat events. Helix provides discovery, audience samples and category observations. Discovery refreshes every 60 seconds and can monitor up to ten creators at once. An offline creator remains eligible to reconnect for 300 seconds before replacement is considered. Stable aliases preserve continuity across sessions. The dashboard can display historical creators and uses UTC throughout.

## Chat Intelligence

The ingestion gateway strips URLs and normalizes messages before classification. A local MiniLM encoder and logistic regression heads assign intents and technical topics. Emote evidence supplements text where it provides a useful signal. A separate detector flags farewells, which can coincide with a reaction or another intent.

| Signal | Interpretation |
|---|---|
| Question or content request | A request for clarification or stream content |
| Technical issue | A report about audio, video, connectivity or another operational concern |
| Positive or negative feedback | An explicit favorable or critical response |
| Reaction | A response to the stream or chat context |
| Other or unclassified | A classified message outside the named intents, or insufficient evidence to assign an intent |

Intent shares use all observed messages. Technical-topic shares use every message assigned the technical-issue intent, including reports with an unclassified topic. Classification coverage is the proportion of observed messages assigned any intent. A reported issue provides a reason to investigate. Its presence alone cannot establish that the technical problem occurred.

[Intent and technical-topic distributions](assets/streamlit/04_chat_intelligence.png) · [Historical signal trends](assets/streamlit/05_chat_signal_trends.png)

## Audience Analytics and Category History

Audience means are weighted by the number of online viewer samples. Offline observations carry no viewer count. The audience view presents an average-viewer series and a separate peak KPI.

Each minute-level audience aggregate retains the latest category observed in that aggregate. The category distribution uses minutes with one known category aggregate. Several aggregates in a minute are shown as mixed observations. Missing minutes remain absent, and a switch within one aggregate is represented by its last observation. Window boundaries give the resolution of the history.

[Audience trend](assets/streamlit/02_audience_analytics.png) · [Historical category view](assets/streamlit/03_category_history.png)

## Stream Lifecycle

The lifecycle view estimates whether an observed offline transition likely reflects a planned ending, an unexpected interruption or insufficient evidence. It compares complete observed windows using chat volume, farewell share, classification coverage, concern signals and reconnect behavior. Source-transport disruptions are tracked separately.

The policy requires three baseline minutes, two offline minutes, at least 30 baseline messages, 80% farewell evaluation coverage and 60% classification coverage. The planned-ending branch allows an offline activity ratio of at most 35% and requires at least five farewells with a share of at least 10%. The interruption branch considers retained activity, fewer farewells and increased concern. In a recorded example, three minutes before an offline observation contained 1,602 messages and 268 farewells. Four observed offline minutes contained six messages, supporting a likely planned ending. [Lifecycle evidence](assets/streamlit/06_stream_lifecycle.png)

## Anomalies and Recommendations

The `robust-mad-v3` detector compares finalized minute windows with up to 30 minutes of preceding history. It requires at least 15 eligible baseline samples and uses median absolute deviation with metric-specific thresholds. Technical signals can use both counts and shares. Detection scores quantify deviation relative to a threshold.

Evaluation uses source gaps already recorded at the time of the decision. Conflicting intervals can exclude a current window or its baseline samples. Separate Spark queries persist source health and aggregate windows, so a later gap can qualify an already evaluated window. Stored terminal decisions are not retroactively recomputed.

The `insight-v9` policy weighs evidence sufficiency, recent activity and related actionable windows. Repeated signals can form an episode with one representative recommendation. Direct actions such as checking audio input use deterministic rules. Eligible ambiguous cases go to local Qwen3 with a constrained action set and validated output. The model receives structured evidence. A failed model response can fall back to a deterministic decision.

### Highlights and Follow-Up

A highlight candidate requires at least 50 messages, at least 2× baseline activity and a reaction-share increase of at least ten percentage points. Related matching windows form a segment. Its representative minute is the one with the highest message-volume ratio against its baseline. The table shows the message count for that minute. A candidate helps locate footage for manual review.

Follow-up uses later, complete finalized minutes with sufficient stream continuity. It compares the original signal, historical baseline and subsequent observation. Outcomes describe movement toward baseline, weakening, persistence, strengthening, reversal or insufficient evidence. The system has no evidence of whether a creator received or acted on a suggestion.

[Historical highlight view](assets/streamlit/07_highlight_moments.png) · [Audio recommendation](assets/streamlit/08_technical_insight.png) · [Local model recommendation and follow-up](assets/streamlit/09_llm_recommendation.png)

## Data Quality and Scope

The dashboard combines overlapping recorded gap intervals when calculating affected time. It shows planned stops, unexpected disruptions, freshness, classification coverage and generation failures. A forced termination or unavailable Kafka broker can leave a gap unrecorded. The [operating notes](development-notes.md#failure-recovery-and-data-retention) describe the shutdown and retention boundaries.

This time-limited, educational demonstration uses a Privacy by Design approach. It avoids viewer profiling and marketing analysis. Raw messages and viewer usernames are not retained. The plan is to delete the collected runtime data after project completion. Aliases hide creator names in the presentation, although precise dates and category histories can still permit identification.

[Historical quality and gap view](assets/streamlit/10_data_quality.png) · [Coverage and anomaly view](assets/streamlit/11_data_quality.png)

The archived screenshots illustrate the recorded run. Some predate the final category, highlight and technical-share labels.
