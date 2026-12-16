import json
from itertools import cycle, islice
from pathlib import Path
from time import perf_counter

import numpy as np

from src.nlp.dataset import load_dataset
from src.nlp.model_persistence import load_classifier
from src.nlp.normalization import NormalizedMessage
from src.nlp.semantic_classifier import load_encoder

BATCH_SIZES = (1, 8, 16, 32, 64)
SAMPLE_COUNT = 3200

OUTPUT_PATH = Path("artifacts/ml/batch_metrics.json")


def main() -> None:
    classifier = load_classifier(load_encoder())

    validation = [
        NormalizedMessage(e.text, (), 0, 0) for e in load_dataset() if e.split == "validation"
    ]

    messages = list(islice(cycle(validation), SAMPLE_COUNT))

    reference = [classifier.classify(message) for message in validation]

    results = []

    for batch_size in BATCH_SIZES:
        parity = []

        for start in range(0, len(validation), batch_size):
            parity.extend(classifier.classify_batch(validation[start : start + batch_size]))

        assert [(r.intent, r.topic, r.model_version) for r in parity] == [
            (r.intent, r.topic, r.model_version) for r in reference
        ]

        np.testing.assert_allclose(
            [r.confidence for r in parity],
            [r.confidence for r in reference],
            rtol=1e-4,
            atol=1e-6,
        )

        classifier.classify_batch(messages[:batch_size])

        latencies = []
        processed = 0

        started = perf_counter()

        for start in range(0, SAMPLE_COUNT, batch_size):
            batch = messages[start : start + batch_size]

            batch_started = perf_counter()
            predictions = classifier.classify_batch(batch)

            latencies.append((perf_counter() - batch_started) * 1000)

            processed += len(predictions)

        elapsed = perf_counter() - started

        assert processed == SAMPLE_COUNT

        results.append(
            {
                "batch_size": batch_size,
                "messages": processed,
                "elapsed_seconds": elapsed,
                "messages_per_second": processed / elapsed,
                "mean_batch_ms": float(np.mean(latencies)),
                "p95_batch_ms": float(np.percentile(latencies, 95)),
                "prediction_parity": True,
            }
        )

    OUTPUT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    OUTPUT_PATH.write_text(
        json.dumps(results, indent=2),
        encoding="utf-8",
    )

    print(f"{'Batch':>8}{'Messages/s':>15}{'Mean ms':>12}{'P95 ms':>12}{'Parity':>10}")

    for row in results:
        print(
            f"{row['batch_size']:>8}"
            f"{row['messages_per_second']:>15.2f}"
            f"{row['mean_batch_ms']:>12.2f}"
            f"{row['p95_batch_ms']:>12.2f}"
            f"{'PASS':>10}"
        )

    print(f"\nResults saved: {OUTPUT_PATH}")
    print("Batch benchmark: PASS")


if __name__ == "__main__":
    main()
