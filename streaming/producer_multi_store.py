#!/usr/bin/env python3
"""Multi-Store Kafka Producer: simulates 5 concurrent payment gateways."""

import argparse
import glob
import json
import os
import threading
import time
from kafka import KafkaProducer

DEFAULT_DATA_DIR = "/workspace/streaming/replay_data"
TOPIC_RAW = "payguard.transactions.raw"


def stream_gateway(filepath: str, bootstrap: str, rate_per_gw: float, max_per_gw: int, stats: dict, lock: threading.Lock) -> None:
    gw_name = os.path.basename(filepath).replace(".jsonl", "")
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=10,
        batch_size=32768,
    )

    interval = (1.0 / rate_per_gw) if rate_per_gw > 0 else 0.0
    sent = 0
    frauds = 0
    t_start = time.perf_counter()

    with open(filepath, "r", encoding="utf-8") as f:
        for line in f:
            if max_per_gw and sent >= max_per_gw:
                break
            event = json.loads(line)
            event["tx_id"] = f"{gw_name}-{sent:07d}"
            event["ingested_at_ms"] = int(time.time() * 1000)

            producer.send(TOPIC_RAW, key=str(event["merchant_id"]), value=event)
            sent += 1
            frauds += int(event.get("is_fraud", 0))

            if interval > 0:
                target = t_start + sent * interval
                sleep_for = target - time.perf_counter()
                if sleep_for > 0:
                    time.sleep(sleep_for)

            if sent % 1000 == 0:
                print(f"[{gw_name:18s}] sent {sent:>6,} tx (actual frauds in stream: {frauds})", flush=True)

    producer.flush()
    producer.close()
    elapsed = time.perf_counter() - t_start
    with lock:
        stats[gw_name] = (sent, frauds, elapsed)
    print(f"[{gw_name:18s}] DONE: {sent:,} tx in {elapsed:.1f}s ({sent/max(elapsed,0.01):.1f} tx/s)", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="PayGuard Multi-Store Kafka Producer")
    parser.add_argument("--bootstrap", default="kafka:9092", help="Kafka bootstrap server")
    parser.add_argument("--data-dir", default=DEFAULT_DATA_DIR, help="Replay JSONL directory")
    parser.add_argument("--rate", type=float, default=60.0, help="Events/sec per gateway (5 gateways => 5x total)")
    parser.add_argument("--max-per-gateway", type=int, default=4000, help="Max events per gateway (0 = all)")
    args = parser.parse_args()

    files = sorted(glob.glob(os.path.join(args.data_dir, "*.jsonl")))
    if not files:
        raise FileNotFoundError(f"No .jsonl files found in {args.data_dir}. Run prepare_replay_feed.py first.")

    print(f"Launching {len(files)} concurrent store gateways -> {TOPIC_RAW} (~{args.rate * len(files):.0f} total tx/sec)...")
    stats = {}
    lock = threading.Lock()
    threads = [
        threading.Thread(
            target=stream_gateway,
            args=(fp, args.bootstrap, args.rate, args.max_per_gateway, stats, lock),
        )
        for fp in files
    ]

    t0 = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    total_sent = sum(v[0] for v in stats.values())
    total_frauds = sum(v[1] for v in stats.values())
    total_sec = time.perf_counter() - t0
    print(f"\n=== Replay Complete: {total_sent:,} tx ({total_frauds} ground-truth frauds) in {total_sec:.1f}s ({total_sent/total_sec:.1f} tx/s) ===")


if __name__ == "__main__":
    main()