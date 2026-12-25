#!/usr/bin/env python3
import argparse
import csv
import json
import subprocess
from collections import deque
from itertools import islice
from pathlib import Path
from tempfile import TemporaryFile

BATCH_SIZE = 1000

parser = argparse.ArgumentParser()
parser.add_argument("--limit", type=int, help="Сколько строк CSV отправить")
parser.add_argument("--project-name", help="Имя проекта Docker Compose")
args = parser.parse_args()
if args.limit is not None and args.limit < 1:
    parser.error("--limit должен быть положительным")

project_dir = Path(__file__).resolve().parent
csv_path = (
    project_dir
    / "data"
    / "OnlineRetail_Cleaned_from_missing_docuplicate1.csv"
)

cmd = ["docker", "compose"]
if args.project_name:
    cmd += ["--project-name", args.project_name]
cmd += [
    "exec", "-T", "kafka",
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", "kafka:9092",
    "--topic", "online_retail_stream",
    "--producer-property", "acks=all",
    "--producer-property", "enable.idempotence=true",
    "--producer-property", "request.timeout.ms=30000",
    "--producer-property", "delivery.timeout.ms=180000",
    "--producer-property", "retries=10",
    "--producer-property",
    "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
]

with csv_path.open(encoding="utf-8-sig", newline="") as source, TemporaryFile() as errors:
    rows = csv.DictReader(source)
    proc = subprocess.Popen(
        cmd, cwd=project_dir, stdin=subprocess.PIPE, stderr=errors, text=True, encoding="utf-8"
    )
    batch = []
    sent = 0
    business_errors = 0
    json_errors = 0
    try:
        for i, row in enumerate(islice(rows, args.limit), start=1):
            if i % 25 == 0:
                line = '{"broken_json_payload": 12345'
                json_errors += 1
            else:
                if i % 10 == 0:
                    row["Quantity"] = "-1"
                    business_errors += 1
                line = json.dumps(row, ensure_ascii=False)

            batch.append(line + "\n")
            if len(batch) == BATCH_SIZE:
                proc.stdin.write("".join(batch))
                proc.stdin.flush()
                batch.clear()
                sent = i
                print(f"Передано продюсеру: {sent}", flush=True)

        if batch:
            proc.stdin.write("".join(batch))
            sent += len(batch)
    finally:
        try:
            proc.stdin.close()
        finally:
            return_code = proc.wait()
            errors.seek(0)
            failed = deque(
                (line for line in errors if b" ERROR " in line),
                maxlen=5,
            )
            if return_code != 0 or failed:
                for line in failed:
                    print(line.decode("utf-8", errors="replace").rstrip())
                raise SystemExit("Kafka producer сообщил об ошибке доставки")

print(f"Передано продюсеру: {sent}")
print(f"Без внесённых ошибок: {sent - business_errors - json_errors}")
print(f"Ошибок количества: {business_errors}, битых JSON: {json_errors}")
