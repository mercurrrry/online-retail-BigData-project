#!/usr/bin/env python3
import argparse
import csv
import json
import subprocess
import time
from itertools import islice
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--limit", type=int, help="Сколько строк CSV отправить")
args = parser.parse_args()
if args.limit is not None and args.limit < 1:
    parser.error("--limit должен быть положительным")

project_dir = Path(__file__).resolve().parent
csv_path = (
    project_dir
    / "data"
    / "OnlineRetail_Cleaned_from_missing_docuplicate1.csv"
)

cmd = [
    "docker", "compose", "exec", "-T", "kafka",
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", "kafka:9092",
    "--topic", "online_retail_stream",
    "--producer-property",
    "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
]

with csv_path.open(encoding="utf-8-sig", newline="") as source:
    rows = csv.DictReader(source)
    proc = subprocess.Popen(
        cmd, cwd=project_dir, stdin=subprocess.PIPE, text=True, encoding="utf-8"
    )
    try:
        for i, row in enumerate(islice(rows, args.limit), start=1):
            if i % 25 == 0:
                line = '{"broken_json_payload": 12345'
                tag = "BROKEN_JSON"
            else:
                tag = "VALID"
                if i % 10 == 0:
                    row["Quantity"] = "-1"
                    tag = "BUSINESS_ERROR"
                line = json.dumps(row, ensure_ascii=False)
            proc.stdin.write(line + "\n")
            proc.stdin.flush()
            print(f"[{i}] {tag}", flush=True)
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nОстановка генератора...", flush=True)
    finally:
        proc.stdin.close()
        if proc.wait() != 0:
            raise SystemExit("Kafka producer завершился с ошибкой")
