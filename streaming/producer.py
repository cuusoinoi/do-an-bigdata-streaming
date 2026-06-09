"""
Gửi 1 Kafka message / user test từ user_profile.parquet.

Mỗi message = msno + 25 cột profile (27 feature model) + event_time (giả lập: base + seq giây, không phải giờ log KKBox).
Không gửi is_churn (nhãn chỉ ở parquet, dùng khi summarize).

Run AFTER Spark streaming query is active:

  python streaming/producer.py
  python streaming/producer.py --rate 2000 --max-rows 1000
"""
import argparse
import json
import math
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from scoring import PROFILE_COLS, load_profile_table

DEFAULT_PROFILE = ROOT / "artifacts" / "user_profile.parquet"
TOPIC = "kkbox-user-logs"
BOOTSTRAP = "localhost:9092"
EVENT_BASE = datetime(2017, 3, 31, 12, 0, 0)


def _serialize_profile_value(col: str, value):
    if col == "gender":
        if value is None or (isinstance(value, float) and math.isnan(value)):
            return "unknown"
        return str(value)
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return 0
    if col in ("bd", "city", "registered_via", "membership_days", "cluster_label"):
        return int(value)
    return float(value)


def row_to_event(row: pd.Series, seq: int) -> dict:
    event = {
        "msno": row["msno"],
        "event_time": (EVENT_BASE + timedelta(seconds=seq)).strftime("%Y-%m-%dT%H:%M:%S"),
    }
    for col in PROFILE_COLS:
        event[col] = _serialize_profile_value(col, row.get(col))
    return event


def main():
    parser = argparse.ArgumentParser(description="KKBox Kafka producer (1 message / user test)")
    parser.add_argument("--profile", type=Path, default=DEFAULT_PROFILE)
    parser.add_argument("--bootstrap", default=BOOTSTRAP)
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--rate", type=float, default=500, help="messages per second")
    parser.add_argument("--max-rows", type=int, default=0, help="0 = all users")
    args = parser.parse_args()

    if not args.profile.exists():
        raise FileNotFoundError(f"Profile not found: {args.profile}")

    profile = load_profile_table(args.profile)[["msno", *PROFILE_COLS]]
    if args.max_rows > 0:
        profile = profile.head(args.max_rows)

    if profile.empty:
        raise RuntimeError("No users in profile.")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        linger_ms=5,
    )

    delay = 1.0 / args.rate if args.rate > 0 else 0
    total = len(profile)
    print(
        f"Sending {total:,} user messages to {args.topic} @ {args.bootstrap} "
        f"({args.rate} msg/s, {len(PROFILE_COLS)} profile cols, no label)"
    )

    t0 = time.time()
    for i, (_, row) in enumerate(profile.iterrows(), start=1):
        event = row_to_event(row, i)
        producer.send(args.topic, key=event["msno"], value=event)
        if delay:
            time.sleep(delay)
        if i % 5000 == 0 or i == total:
            elapsed = time.time() - t0
            print(f"  {i:,}/{total:,} sent ({i/elapsed:.0f} msg/s)")

    producer.flush()
    producer.close()
    print(f"Done. {total:,} messages in {time.time()-t0:.1f}s")


if __name__ == "__main__":
    main()
