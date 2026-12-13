import fcntl
import signal
from time import monotonic

import pyarrow as pa

from broker import ANSWERS, SINK_GROUP, commit, consumer, decode, log, poll
from warehouse import ANCHOR, ANSWERS as TABLE, ANSWER_SCHEMA, ARROW_SCHEMA, catalog

BATCH_SIZE = 10
FLUSH_SECONDS = 5


def run():
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    lake = catalog()
    lake.create_namespace_if_not_exists("streaming")
    table = lake.create_table_if_not_exists(TABLE, schema=ANSWER_SCHEMA)
    written = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    pending = {}
    last_message = None
    pending_count = 0
    deadline = 0.0
    reader = consumer(ANSWERS, SINK_GROUP)
    log("sink_start", group=SINK_GROUP, existing=len(written), table=TABLE)
    try:
        while running or last_message is not None:
            msg = poll(reader, 0.5) if running else None
            if msg is not None:
                if last_message is None:
                    deadline = monotonic() + FLUSH_SECONDS
                row = decode(ANSWERS, msg)
                key = row["vacancy_id"]
                if key not in written:
                    pending.setdefault(key, row)
                last_message = msg
                pending_count += 1
            if last_message is not None and (pending_count >= BATCH_SIZE or monotonic() >= deadline or not running):
                added = len(pending)
                if added:
                    table.append(pa.Table.from_pylist(list(pending.values()), schema=ARROW_SCHEMA))
                    written.update(pending)
                commit(reader, last_message)
                log("iceberg_commit", added=added, duplicates_skipped=pending_count - added,
                    total=len(written), committed_offset=last_message.offset() + 1,
                    snapshot_id=table.current_snapshot().snapshot_id if written else None)
                last_message = None
                pending_count = 0
                pending.clear()
    finally:
        reader.close()
        log("sink_stop", rows=len(written))


if __name__ == "__main__":
    with (ANCHOR / ".sink.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run()
