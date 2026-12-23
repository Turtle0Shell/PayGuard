#!/usr/bin/env python3
"""MapReduce Mapper: emits (mcc|use_chip) -> (1, is_fraud, amount, fraud_amount)."""

import csv
import sys


def main() -> None:
    write = sys.stdout.write
    for line in sys.stdin:
        if not line or line.startswith("User,"):
            continue
        if '"' in line:
            try:
                row = next(csv.reader([line]))
            except Exception:
                continue
        else:
            row = line.rstrip("\r\n").split(",")

        if len(row) < 15:
            continue

        try:
            amt_str = row[6].strip()
            amount = float(amt_str[1:]) if amt_str.startswith("$") else float(amt_str.replace("$", "").replace(",", ""))
        except ValueError:
            continue

        use_chip = row[7].strip()
        mcc = row[12].strip().zfill(4)
        is_fraud = 1 if row[14].strip() == "Yes" else 0
        fraud_amt = amount if is_fraud else 0.0

        write(f"{mcc}|{use_chip}\t1,{is_fraud},{amount:.4f},{fraud_amt:.4f}\n")


if __name__ == "__main__":
    main()