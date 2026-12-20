"""백엔드 서비스가 Kafka를 직접 읽어 ClickHouse에 넣는 방식의 최소 구현.

ClickHouse에 INSERT한 뒤 오프셋을 커밋한다(at-least-once). run-kafka.sh가 호출한다.
  backend_consumer.py <토픽> <그룹> <테이블> --batch N --total N [--crash-after-insert] [--token]
"""
import argparse
import json
import os
import urllib.parse
import urllib.request

from confluent_kafka import Consumer

p = argparse.ArgumentParser()
p.add_argument("topic"); p.add_argument("group"); p.add_argument("table")
p.add_argument("--batch", type=int, required=True)
p.add_argument("--total", type=int, required=True)
p.add_argument("--crash-after-insert", action="store_true", help="INSERT 직후, 커밋 전에 프로세스를 강제 종료")
p.add_argument("--token", action="store_true", help="오프셋 범위를 insert_deduplication_token으로 보낸다")
a = p.parse_args()

consumer = Consumer({"bootstrap.servers": "localhost:19092", "group.id": a.group,
                     "enable.auto.commit": False, "auto.offset.reset": "earliest",
                     "session.timeout.ms": 6000})
consumer.subscribe([a.topic])


def insert(msgs):
    params = {"query": f"INSERT INTO {a.table} FORMAT JSONEachRow"}
    if a.token:
        params["insert_deduplication_token"] = f"{a.topic}:{msgs[0].partition()}:{msgs[0].offset()}-{msgs[-1].offset()}"
    body = "\n".join(json.dumps({**json.loads(m.value()), "p": m.partition(), "o": m.offset()}) for m in msgs)
    urllib.request.urlopen("http://localhost:18123/?" + urllib.parse.urlencode(params), body.encode()).read()


done, buf = 0, []
while done < a.total:
    for m in consumer.consume(a.batch - len(buf), timeout=10):
        if m.error():
            raise SystemExit(m.error())
        buf.append(m)
    if len(buf) == a.batch or done + len(buf) == a.total:
        insert(buf)
        if a.crash_after_insert:
            os._exit(137)
        consumer.commit(asynchronous=False)
        done, buf = done + len(buf), []
consumer.close()
