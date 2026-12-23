#!/usr/bin/env python3
"""MapReduce Combiner: pre-aggregates partial counts and dollar sums per map split."""

import sys


def emit(key: str, tx_cnt: int, fr_cnt: int, tot_amt: float, fr_amt: float) -> None:
    sys.stdout.write(f"{key}\t{tx_cnt},{fr_cnt},{tot_amt:.4f},{fr_amt:.4f}\n")


def main() -> None:
    cur_key = None
    tx_cnt = 0
    fr_cnt = 0
    tot_amt = 0.0
    fr_amt = 0.0

    for line in sys.stdin:
        parts = line.rstrip("\r\n").split("\t", 1)
        if len(parts) != 2:
            continue
        key, val = parts
        c_tx, c_fr, c_tot, c_famt = val.split(",")

        if key == cur_key:
            tx_cnt += int(c_tx)
            fr_cnt += int(c_fr)
            tot_amt += float(c_tot)
            fr_amt += float(c_famt)
        else:
            if cur_key is not None:
                emit(cur_key, tx_cnt, fr_cnt, tot_amt, fr_amt)
            cur_key = key
            tx_cnt = int(c_tx)
            fr_cnt = int(c_fr)
            tot_amt = float(c_tot)
            fr_amt = float(c_famt)

    if cur_key is not None:
        emit(cur_key, tx_cnt, fr_cnt, tot_amt, fr_amt)


if __name__ == "__main__":
    main()