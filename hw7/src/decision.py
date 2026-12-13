import signal

from broker import (
    ANSWERS, DECISION_GROUP, VACANCIES, commit, consumer, decode, log, now, poll, producer, publish,
)
from classifier import DELAY, MODEL, classify


def main():
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    reader = consumer(VACANCIES, DECISION_GROUP)
    writer = producer()
    log("decision_start", group=DECISION_GROUP, model=MODEL, delay_seconds=DELAY)
    try:
        while running:
            msg = poll(reader, 0.5)
            if msg is None:
                continue
            vacancy = decode(VACANCIES, msg)
            log("received", vacancy_id=vacancy["vacancy_id"], partition=msg.partition(), offset=msg.offset())
            grade, work_format = classify(vacancy["name"], vacancy["description"])
            payload = dict(
                vacancy_id=vacancy["vacancy_id"], grade=grade, work_format=work_format,
                model=MODEL, answered_at=now(),
            )
            answer = publish(writer, ANSWERS, payload)
            commit(reader, msg)
            log("classified", vacancy_id=vacancy["vacancy_id"], kafka_offset=msg.offset(),
                committed_offset=msg.offset() + 1, answer_offset=answer.offset())
    finally:
        reader.close()
        log("decision_stop")


if __name__ == "__main__":
    main()
