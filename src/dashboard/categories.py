from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any


@dataclass(frozen=True)
class CategoryPeriod:
    start: datetime
    end: datetime
    kind: str
    category_id: str | None
    observed_minutes: int


def category_key(
    rows: list[dict[str, Any]],
) -> tuple[str, str | None]:
    if len(rows) != 1:
        return "MIXED", None

    row = rows[0]

    if row["status"] == "OFFLINE":
        return "OFFLINE", None

    category_id = row.get("category_id")

    if row["status"] != "ONLINE" or not category_id:
        return "UNAVAILABLE", None

    return "ONLINE", category_id


def category_label(
    kind: str,
    category_id: str | None,
    catalog: dict[str, str],
) -> str:
    if kind == "OFFLINE":
        return "Offline"

    if kind == "MIXED":
        return "Mixed observations"

    if category_id is None:
        return "Category unavailable"

    return catalog.get(
        category_id,
        f"Category {category_id} (name unavailable)",
    )


def latest_category(
    rows: list[dict[str, Any]],
    catalog: dict[str, str],
) -> str:
    if not rows:
        return "No observation"

    latest_at = max(row["last_observed_at"] for row in rows)

    latest_rows = [row for row in rows if row["last_observed_at"] == latest_at]

    kind, category_id = category_key(latest_rows)

    return category_label(
        kind,
        category_id,
        catalog,
    )


def build_category_periods(
    rows: list[dict[str, Any]],
) -> list[CategoryPeriod]:
    grouped: dict[datetime, list[dict[str, Any]]] = defaultdict(list)

    for row in rows:
        grouped[row["window_start"]].append(row)

    periods: list[CategoryPeriod] = []

    for start in sorted(grouped):
        records = grouped[start]

        kind, category_id = category_key(records)

        end = max(row["window_end"] for row in records)

        if periods:
            previous = periods[-1]

            if (
                previous.end == start
                and previous.kind == kind
                and previous.category_id == category_id
            ):
                periods[-1] = replace(
                    previous,
                    end=end,
                    observed_minutes=previous.observed_minutes + 1,
                )

                continue

        periods.append(
            CategoryPeriod(
                start=start,
                end=end,
                kind=kind,
                category_id=category_id,
                observed_minutes=1,
            )
        )

    return periods


def category_distribution(
    periods: list[CategoryPeriod],
) -> dict[str, int]:
    counts: Counter[str] = Counter()

    for period in periods:
        if period.kind == "ONLINE" and period.category_id is not None:
            counts[period.category_id] += period.observed_minutes

    return dict(counts.most_common())
