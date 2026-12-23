#!/usr/bin/env bash
set -euo pipefail

STREAM_JAR=$(ls /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -n 1)
if [ -z "${STREAM_JAR:-}" ]; then
  echo "ERROR: hadoop-streaming jar not found in /opt/hadoop/share/hadoop/tools/lib/"
  exit 1
fi
echo "[info] Using Streaming JAR: $STREAM_JAR"

BRONZE_CSV="/data/bronze/transactions/credit_card_transactions-ibm_v2.csv"
BENCH_IN="/data/benchmarks"
BENCH_OUT="/data/gold/benchmarks"
TIMINGS_LOCAL="/tmp/mr_timings.csv"

hdfs dfs -mkdir -p "$BENCH_IN" "$BENCH_OUT"

# 1. Create identical scaled CSV inputs in HDFS (100K, 1M, 5M rows)
create_slice() {
  local label="$1"
  local rows="$2"
  local dst="$BENCH_IN/tx_${label}.csv"
  if hdfs dfs -test -e "$dst"; then
    echo "[skip] HDFS slice exists: $dst"
  else
    echo "[slice] Creating $dst ($rows rows)..."
    local lines=$((rows + 1))
    ( set +o pipefail; hdfs dfs -cat "$BRONZE_CSV" | head -n "$lines" > "/tmp/tx_${label}.csv" )
    hdfs dfs -put -f "/tmp/tx_${label}.csv" "$dst"
    rm -f "/tmp/tx_${label}.csv"
  fi
}

create_slice "100k" 100000
create_slice "1m"   1000000
create_slice "5m"   5000000

echo "engine,scale_label,rows,combiner,elapsed_sec,output_path" > "$TIMINGS_LOCAL"

# 2. Run Hadoop Streaming job helper (AM=768MB so 2 map containers fit in our 3072MB NodeManager)
run_mr() {
  local label="$1"
  local rows="$2"
  local input_path="$3"
  local use_combiner="$4"
  local tag="${label}_comb_${use_combiner}"
  local out_dir="$BENCH_OUT/mr_out_${tag}"

  hdfs dfs -rm -r -f "$out_dir" >/dev/null 2>&1 || true

  echo ""
  echo "============================================================"
  echo "[MR] Running scale=${label} (${rows} rows) | combiner=${use_combiner}"
  echo "============================================================"

  local cmd=(
    hadoop jar "$STREAM_JAR"
    -D "mapreduce.job.name=PayGuard-MR-${tag}"
    -D "yarn.app.mapreduce.am.resource.mb=768"
    -D "mapreduce.map.memory.mb=1024"
    -D "mapreduce.reduce.memory.mb=1024"
    -D "mapreduce.job.reduces=1"
    -files "/mapreduce/mapper.py,/mapreduce/combiner.py,/mapreduce/reducer.py"
    -input "$input_path"
    -output "$out_dir"
    -mapper "python3 mapper.py"
    -reducer "python3 reducer.py"
  )
  if [ "$use_combiner" = "yes" ]; then
    cmd+=( -combiner "python3 combiner.py" )
  fi

  local t0 t1 elapsed
  t0=$(date +%s.%N)
  "${cmd[@]}"
  t1=$(date +%s.%N)
  elapsed=$(python3 -c "print(f'{${t1} - ${t0}:.3f}')")

  echo "[MR] Completed scale=${label} (combiner=${use_combiner}) in ${elapsed}s"
  echo "Hadoop MapReduce,${label},${rows},${use_combiner},${elapsed},${out_dir}" >> "$TIMINGS_LOCAL"
}

# 3. Scalability sweep (with Combiner) + 1M Combiner ablation (without Combiner)
run_mr "100k"  100000   "$BENCH_IN/tx_100k.csv"  "yes"
run_mr "1m"    1000000  "$BENCH_IN/tx_1m.csv"    "yes"
run_mr "1m"    1000000  "$BENCH_IN/tx_1m.csv"    "no"
run_mr "5m"    5000000  "$BENCH_IN/tx_5m.csv"    "yes"
run_mr "24.4m" 24386900 "$BRONZE_CSV"            "yes"

hdfs dfs -put -f "$TIMINGS_LOCAL" "$BENCH_OUT/mr_timings.csv"

echo ""
echo "=== Hadoop MapReduce Benchmark Summary ==="
cat "$TIMINGS_LOCAL"
echo ""
echo "Sample output (Top 5 rows from 24.4M run):"
hdfs dfs -cat "$BENCH_OUT/mr_out_24.4m_comb_yes/part-00000" | head -n 5