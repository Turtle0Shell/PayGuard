#!/usr/bin/env python3
"""Live SOC Alert Console: displays real-time fraud alerts from payguard.fraud.alerts."""

import argparse
import json
from kafka import KafkaConsumer

RED = "\033[91m"
YELLOW = "\033[93m"
CYAN = "\033[96m"
GREEN = "\033[92m"
RESET = "\033[0m"
BOLD = "\033[1m"


def main() -> None:
    parser = argparse.ArgumentParser(description="PayGuard Live Fraud Alert Consumer")
    parser.add_argument("--bootstrap", default="kafka:9092", help="Kafka bootstrap server")
    parser.add_argument("--from-beginning", action="store_true", help="Read existing alerts too")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        "payguard.fraud.alerts",
        bootstrap_servers=args.bootstrap,
        auto_offset_reset="earliest" if args.from_beginning else "latest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print(f"{BOLD}=== PayGuard Live Fraud Defense Console (Topic: payguard.fraud.alerts) ==={RESET}")
    counts = {"BLOCK": 0, "ALERT": 0, "REVIEW": 0, "COLD_START": 0, "CONFIRMED_FRAUD": 0}

    try:
        for msg in consumer:
            a = msg.value
            dec = a["decision"]
            counts[dec] = counts.get(dec, 0) + 1
            if a.get("is_unseen_store") == 1:
                counts["COLD_START"] += 1
            if a.get("is_fraud") == 1:
                counts["CONFIRMED_FRAUD"] += 1

            color = RED if dec == "BLOCK" else (YELLOW if dec == "ALERT" else CYAN)
            cs_tag = f" {RED}[COLD-START STORE]{RESET}" if a.get("is_unseen_store") == 1 else ""
            gt_tag = f"{GREEN}[TRUE FRAUD]{RESET}" if a.get("is_fraud") == 1 else "[FP/REVIEW]"

            print(
                f"{color}{BOLD}[{dec:6s}]{RESET} p={a['prob_fraud']:.3f} | "
                f"${a['amount']:>8.2f} | {a['use_chip']:<18s} | "
                f"{a['store_name'][:28]:<28s} ({a['merchant_state']}) | "
                f"lat={a['latency_ms']}ms | {gt_tag}{cs_tag}",
                flush=True,
            )
    except KeyboardInterrupt:
        print(f"\n{BOLD}=== Session Summary ==={RESET}")
        for k, v in counts.items():
            print(f"  {k:16s}: {v:,}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()