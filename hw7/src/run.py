import argparse
import csv
import json
import os
import signal
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from time import monotonic, sleep

from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec
from confluent_kafka import ConsumerGroupTopicPartitions

from broker import ANSWERS, BOOTSTRAP, DECISION_GROUP, ROOT, SINK_GROUP, VACANCIES, load_batch, now
from verify import export
from warehouse import ANSWERS as TABLE
from warehouse import catalog

PROJECT = "vkedu-hw7-php"


def new_topics(admin):
    existing = admin.list_topics(timeout=10).topics
    names = (VACANCIES, ANSWERS)
    if any(name in existing for name in names):
        raise RuntimeError("Для эксперимента нужен новый брокер без топиков vacancies и answers")
    for future in admin.create_topics([NewTopic(name, 1, 1) for name in names]).values():
        future.result(timeout=15)


def child(script, path, *args):
    with path.open("w", encoding="utf-8") as output:
        return subprocess.Popen(
            [sys.executable, "-u", str(ROOT / "src" / f"{script}.py"), *map(str, args)],
            stdout=output, stderr=subprocess.STDOUT, env={**os.environ, "PYTHONUNBUFFERED": "1"},
        )


def read_events(path, event):
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    return [
        row for row in (json.loads(line) for line in lines if line.endswith("\n") and line.startswith("{"))
        if row["event"] == event
    ]


def cli_lag(path, phase):
    with path.open("a", encoding="utf-8") as stream:
        stream.write(f"\n{now()} {phase}\n")
        stream.flush()
        for group in (DECISION_GROUP, SINK_GROUP):
            subprocess.run(
                ["docker", "compose", "-p", PROJECT, "-f", str(ROOT / "compose.yaml"),
                 "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                 "--bootstrap-server", "kafka:29092", "--describe", "--group", group],
                stdout=stream, stderr=subprocess.STDOUT, timeout=20, check=True,
            )


def offsets(admin, topic, group):
    partition = TopicPartition(topic, 0)
    last = admin.list_offsets({partition: OffsetSpec.latest()}, request_timeout=5)[partition].result().offset
    request = ConsumerGroupTopicPartitions(group, [partition])
    committed = admin.list_consumer_group_offsets([request], request_timeout=5)[group].result().topic_partitions[0]
    if committed.error is not None:
        raise RuntimeError(str(committed.error))
    return last, max(0, committed.offset)


def check_process(process, name):
    if process.poll() is not None:
        raise RuntimeError(f"{name} завершился с кодом {process.returncode}. См. журнал {name}")


def elapsed(start, finish):
    return (datetime.fromisoformat(finish) - datetime.fromisoformat(start)).total_seconds()


def run(batch, logs, results, pause):
    expected = len(load_batch(batch))
    if expected < 150:
        raise ValueError("Нужно минимум 150 вакансий")
    if catalog().table_exists(TABLE):
        raise RuntimeError(f"Для замера нужна свежая копия каталога без таблицы {TABLE}")
    logs.mkdir(parents=True, exist_ok=True)
    results.mkdir(parents=True, exist_ok=True)
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    new_topics(admin)
    first_log, second_log = logs / "decision-before.log", logs / "decision-after.log"
    cli_log = logs / "kafka-groups.log"
    processes = []
    records = []
    started = monotonic()

    def sample(phase):
        end, decision_offset = offsets(admin, VACANCIES, DECISION_GROUP)
        answer_end, sink_offset = offsets(admin, ANSWERS, SINK_GROUP)
        table = catalog()
        rows = len(table.load_table(TABLE).scan().to_arrow()) if table.table_exists(TABLE) else 0
        record = dict(at=now(), elapsed_s=round(monotonic() - started, 3), phase=phase, sent=end,
                      decision_offset=decision_offset, kafka_lag=end - decision_offset,
                      answers=answer_end, sink_offset=sink_offset, sink_lag=answer_end - sink_offset,
                      iceberg_rows=rows, end_to_end_lag=end - rows)
        records.append(record)
        print(json.dumps(record, ensure_ascii=False), flush=True)
        return record

    try:
        sink = child("sink", logs / "sink.log")
        processes.append(sink)
        sender = child("producer", logs / "producer.log", "--batch", batch)
        processes.append(sender)
        if sender.wait(timeout=70):
            raise RuntimeError("Ошибка отправителя. См. producer.log")
        first = child("decision", first_log)
        processes.append(first)
        check_process(sink, "sink.log")
        initial = sample("start")
        next_sample = monotonic() + 5
        while len(read_events(first_log, "classified")) < 75:
            check_process(first, first_log.name)
            check_process(sink, "sink.log")
            if monotonic() - started > 300:
                raise TimeoutError("Сервис не дошёл до 75 записей")
            if monotonic() >= next_sample:
                sample("before_restart")
                next_sample = monotonic() + 5
            sleep(0.2)
        first.kill()
        first.wait(timeout=10)
        stopped_at = now()
        killed = monotonic()
        stopped = sample("sigkill")
        cli_lag(cli_log, "after_SIGKILL")
        while monotonic() - killed < pause:
            check_process(sink, "sink.log")
            if monotonic() >= next_sample:
                sample("paused")
                next_sample = monotonic() + 10
            sleep(0.3)
        before_restart = sample("restart")
        second = child("decision", second_log)
        processes.append(second)
        restarted_at = now()
        limit = monotonic() + 300
        next_sample = 0
        while True:
            check_process(second, second_log.name)
            check_process(sink, "sink.log")
            if monotonic() >= next_sample:
                final = sample("after_restart")
                if final["decision_offset"] == expected and final["sink_offset"] >= expected and final["iceberg_rows"] == expected:
                    final["phase"] = "complete"
                    break
                next_sample = monotonic() + 5
            if monotonic() >= limit:
                raise TimeoutError("Конвейер не обработал весь батч после рестарта")
            sleep(0.25)
        cli_lag(cli_log, "after_completion")
        before = read_events(first_log, "classified")
        after = read_events(second_log, "classified")
        first_after = read_events(second_log, "received")[0]
        assert first.returncode == -signal.SIGKILL
        assert stopped["decision_offset"] == before_restart["decision_offset"] == first_after["offset"]
        assert final["kafka_lag"] == final["sink_lag"] == final["end_to_end_lag"] == 0
        classifications = before + after
        assert [entry["kafka_offset"] for entry in classifications] == list(range(expected))
        active = sum(
            elapsed(read_events(path, "received")[0]["at"], entries[-1]["at"])
            for path, entries in ((first_log, before), (second_log, after))
        )
        wall = elapsed(read_events(logs / "producer.log", "sent")[0]["at"], final["at"])
        summary = dict(
            initial=initial, stopped=stopped, before_restart=before_restart, final=final,
            signal="SIGKILL", exit_code=first.returncode, stopped_at=stopped_at, restarted_at=restarted_at,
            pause_seconds=round(elapsed(stopped_at, restarted_at), 3),
            first_offset_after_restart=first_after["offset"],
            classified_before=len(before), classified_after=len(after),
            active_seconds=round(active, 3), active_per_minute=round(expected * 60 / active, 2),
            end_to_end_seconds=round(wall, 3), end_to_end_per_minute=round(expected * 60 / wall, 2),
        )
        export(batch, results)
        (results / "run-summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(summary, ensure_ascii=False), flush=True)
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        if records:
            with (results / "metrics.csv").open("w", encoding="utf-8", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=records[0])
                writer.writeheader()
                writer.writerows(records)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", type=Path, default=ROOT / "data/batch.jsonl")
    parser.add_argument("--logs", type=Path, default=ROOT / "logs")
    parser.add_argument("--results", type=Path, default=ROOT / "results")
    parser.add_argument("--pause", type=float, default=120)
    args = parser.parse_args()
    run(args.batch, args.logs, args.results, args.pause)
