import argparse

from broker import ROOT, VACANCIES, load_batch, log, now, producer, publish


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", default=ROOT / "data/batch.jsonl")
    args = parser.parse_args()
    rows = load_batch(args.batch)
    if len(rows) < 150 or len({row["vacancy_id"] for row in rows}) != len(rows):
        raise ValueError("Нужно минимум 150 записей с уникальными ID")
    client = producer()
    log("producer_start", selected=len(rows))
    for row in rows:
        payload = dict(
            vacancy_id=row["vacancy_id"], name=row["name"],
            description=row["description"], sent_at=now(),
        )
        msg = publish(client, VACANCIES, payload)
        log("sent", vacancy_id=payload["vacancy_id"], partition=msg.partition(), offset=msg.offset())
    log("producer_complete", sent=len(rows))


if __name__ == "__main__":
    main()
