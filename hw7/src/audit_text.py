import argparse
import csv
import json
from pathlib import Path
from statistics import median
from time import perf_counter

from broker import ROOT, load_batch
from classifier import format_for, normalize

SIZE = 1400
OVERLAP = 180
PRIORITY = {"гибрид": 3, "удалённо": 2, "офис": 1, "не указано": 0}


def chunks(text):
    if len(text) <= SIZE:
        return [text]
    step = SIZE - OVERLAP
    return [text[start:start + SIZE] for start in range(0, len(text) - OVERLAP, step)]


def timed(call):
    measurements = []
    for _ in range(20):
        start = perf_counter()
        answer = call()
        measurements.append((perf_counter() - start) * 1000)
    return answer, median(measurements)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", type=Path, default=ROOT / "data/batch.jsonl")
    parser.add_argument("--output", type=Path, default=ROOT / "results")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    batch = load_batch(args.batch)
    longest = sorted(batch, key=lambda row: (len(row["description"]), row["vacancy_id"]), reverse=True)[:20]
    results = []
    for row in longest:
        title = normalize(row["name"])
        description = normalize(row["description"])
        parts = chunks(description)
        whole, whole_ms = timed(lambda: format_for(f"{title}\n{description}"))
        split, split_ms = timed(lambda: max(
            (format_for(f"{title}\n{part}") for part in parts), key=PRIORITY.__getitem__,
        ))
        head = format_for(f"{title}\n{parts[0]}")
        results.append(dict(vacancy_id=row["vacancy_id"], raw_chars=len(row["description"]),
                            normalized_chars=len(description), chunks=len(parts), whole=whole,
                            split=split, head=head, whole_ms=round(whole_ms, 4), split_ms=round(split_ms, 4)))
    with (args.output / "long-text-audit.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=results[0])
        writer.writeheader()
        writer.writerows(results)
    summary = dict(
        count=len(results), chunk_size=SIZE, overlap=OVERLAP,
        changed_when_chunked=sum(row["whole"] != row["split"] for row in results),
        changed_when_truncated=sum(row["whole"] != row["head"] for row in results),
        total_whole_ms=round(sum(row["whole_ms"] for row in results), 3),
        total_split_ms=round(sum(row["split_ms"] for row in results), 3),
    )
    summary["split_to_whole_ratio"] = round(summary["total_split_ms"] / summary["total_whole_ms"], 2)
    (args.output / "long-text-summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
