#!/usr/bin/env python3
"""
PayGuard End-to-End Defense Command Center — FastAPI Backend Orchestrator & Analytics API.

Serves two unified roles:
1. Live Phase 4B SOC Fraud Defense: Docker cluster health & control, 1-click 3-terminal
   orchestration (Spark Structured Streaming -> Kafka Alert Consumer -> Multi-Gateway Producer),
   live WebSocket log/alert/batch telemetry streaming, and synthetic transaction injection.
2. Phase 1–4A Analytics & Defense Gallery: Static serving of outputs/*.png and dynamic JSON
   parsing of all benchmark, MLlib evaluation, threshold sweep, and streaming audit CSVs.
"""

from __future__ import annotations

import asyncio
import csv
import datetime as dt
import json
import os
import subprocess
import sys
import threading
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

# ── Portable Relative Path Resolution (Zero hardcoded user paths) ──
BACKEND_DIR = Path(__file__).resolve().parent
WEBAPP_DIR = BACKEND_DIR.parent
REPO_ROOT = WEBAPP_DIR.parent
OUTPUTS_DIR = REPO_ROOT / "outputs"
STREAMING_DIR = REPO_ROOT / "streaming"
REPLAY_DATA_DIR = STREAMING_DIR / "replay_data"
RAW_DATA_DIR = REPO_ROOT / "raw_data"

META_PATH = OUTPUTS_DIR / "best_model_metadata.json"
BATCH_METRICS_PATH = OUTPUTS_DIR / "phase4b_batch_metrics.csv"

KAFKA_HOST_BOOTSTRAP = os.environ.get("PAYGUARD_KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC_RAW = "payguard.transactions.raw"
TOPIC_ALERTS = "payguard.fraud.alerts"

REQUIRED_CONTAINERS = [
    "payguard-namenode",
    "payguard-datanode",
    "payguard-resourcemanager",
    "payguard-nodemanager",
    "payguard-spark-master",
    "payguard-spark-worker-1",
    "payguard-spark-worker-2",
    "payguard-jupyter",
    "payguard-kafka",
]

CHART_MANIFEST = [
    {
        "id": "01",
        "filename": "01_yearly_volume_and_fraud_rate.png",
        "phase": "Phase 1–2",
        "title": "01 · Multi-Decade Transaction Volume & Fraud Rate Dynamics (1991–2020)",
        "subtitle": "24.39M transactions across 30 years with chronological 60/20/20 train/val/test split boundaries.",
    },
    {
        "id": "02",
        "filename": "02_channel_and_hourly_risk.png",
        "phase": "Phase 1–2",
        "title": "02 · Payment Channel & Diurnal Hourly Fraud Risk Profile",
        "subtitle": "Online card-not-present transactions exhibit 0.676% fraud rate — 15.7x higher than magnetic swipe.",
    },
    {
        "id": "03",
        "filename": "03_top_mcc_fraud_risk.png",
        "phase": "Phase 1–2",
        "title": "03 · Top High-Risk Merchant Category Codes (ISO 18245 MCC)",
        "subtitle": "Bayesian-smoothed train-only priors led by MCC 5732 (Electronics Stores at 6.694% fraud rate).",
    },
    {
        "id": "04",
        "filename": "04_amount_and_cold_start_risk.png",
        "phase": "Phase 1–2",
        "title": "04 · Ticket Amount Distribution & Unseen Cold-Start Merchant Risk",
        "subtitle": "8,930 unseen cold-start stores in test_20_stream carry 0.350% fraud rate — 3.5x higher than known stores.",
    },
    {
        "id": "05",
        "filename": "05_phase3_scalability_comparison.png",
        "phase": "Phase 3",
        "title": "05 · Distributed Engine Scalability Benchmark (100K → 24.39M Rows)",
        "subtitle": "Wall-clock runtime scaling across Hadoop MapReduce, PySpark RDD, PySpark DataFrame CSV/Parquet, and Pandas.",
    },
    {
        "id": "06",
        "filename": "06_phase3_combiner_and_speedup.png",
        "phase": "Phase 3",
        "title": "06 · MapReduce Local Combiner Shuffle Reduction & 50.79x Parquet Speedup",
        "subtitle": "99.98% shuffle record reduction via Combiner and 1.69s PySpark Silver Parquet vs. 85.84s Hadoop MapReduce.",
    },
    {
        "id": "07",
        "filename": "07_phase4a_model_comparison_and_pr.png",
        "phase": "Phase 4A",
        "title": "07 · Spark MLlib Model Comparison & Precision-Recall Operating Curve",
        "subtitle": "Champion GBT Tuned (60 iters, d=5) achieves 0.20784 Val PR-AUC and 0.9497 ROC-AUC across 4.97M val rows.",
    },
    {
        "id": "08",
        "filename": "08_phase4a_feature_importance_and_cold_start.png",
        "phase": "Phase 4A",
        "title": "08 · Top Feature Importances & Unseen Cold-Start Store Generalization",
        "subtitle": "95.65% fraud recall and 89.39% fraud dollars caught across 8,930 unseen cold-start merchants ($182.4K total saved).",
    },
    {
        "id": "09",
        "filename": "09_phase4b_streaming_throughput_latency.png",
        "phase": "Phase 4B",
        "title": "09 · Phase 4B Structured Streaming Micro-Batch Throughput & End-to-End Latency",
        "subtitle": "20,000-event 5-gateway Kafka replay achieving 100% cold-start fraud recall (24/24) at ~3.29s avg latency.",
    },
]


# ── Request Schemas ──
class Phase4BRunRequest(BaseModel):
    rate: float = Field(default=60.0, ge=1.0, le=5000.0, description="Events/sec per gateway (5 gateways total)")
    max_per_gateway: int = Field(default=4000, ge=0, le=100000, description="Max events per gateway (0 = unlimited)")


class SimulateTxRequest(BaseModel):
    preset_name: Optional[str] = None
    user_id: int = 1317
    card_id: int = 0
    amount: float = 1850.0
    use_chip: str = "Online Transaction"
    merchant_id: str = "-7612125958779127065"
    merchant_city: str = "ONLINE"
    merchant_state: str = "ONLINE"
    merchant_zip: str = "ONLINE"
    mcc: str = "5732"
    mcc_description: str = "Electronics Stores"
    errors: str = "No Error"
    hour: int = Field(default=3, ge=0, le=23)
    is_fraud: int = Field(default=1, ge=0, le=1)
    is_unseen_store: int = Field(default=1, ge=0, le=1)
    store_group: Optional[str] = None


# ── Helper Utilities ──
def resolve_python_executable() -> str:
    """Auto-detect .venv/bin/python if present and kafka-capable, falling back to sys.executable."""
    candidates = [
        REPO_ROOT / ".venv" / "bin" / "python",
        WEBAPP_DIR / ".venv" / "bin" / "python",
    ]
    for candidate in candidates:
        if candidate.exists() and os.access(candidate, os.X_OK):
            try:
                chk = subprocess.run(
                    [str(candidate), "-c", "import kafka"],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=3,
                )
                if chk.returncode == 0:
                    return str(candidate)
            except Exception:
                continue
    return sys.executable


def _to_int(val: Any, default: int = 0) -> int:
    try:
        if val is None or val == "":
            return default
        return int(float(str(val).strip()))
    except (ValueError, TypeError):
        return default


def _to_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(str(val).strip())
    except (ValueError, TypeError):
        return default


def parse_batch_metrics_csv(path: Path = BATCH_METRICS_PATH) -> List[Dict[str, Any]]:
    if not path.exists():
        return []
    rows: List[Dict[str, Any]] = []
    try:
        with open(path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for r in reader:
                if not r or not r.get("batch_id"):
                    continue
                rows.append({
                    "batch_id": _to_int(r.get("batch_id")),
                    "timestamp_utc": (r.get("timestamp_utc") or "").strip(),
                    "batch_rows": _to_int(r.get("batch_rows")),
                    "batch_sec": _to_float(r.get("batch_sec")),
                    "throughput_tps": _to_float(r.get("throughput_tps")),
                    "avg_latency_ms": _to_float(r.get("avg_latency_ms")),
                    "p95_latency_ms": _to_float(r.get("p95_latency_ms")),
                    "alerts_sent": _to_int(r.get("alerts_sent")),
                    "blocks_sent": _to_int(r.get("blocks_sent")),
                    "cold_start_rows": _to_int(r.get("cold_start_rows")),
                    "cold_start_alerts": _to_int(r.get("cold_start_alerts")),
                    "tp": _to_int(r.get("tp")),
                    "fp": _to_int(r.get("fp")),
                    "fn": _to_int(r.get("fn")),
                })
    except Exception:
        return []
    return rows


def read_best_model_metadata() -> Dict[str, Any]:
    if not META_PATH.exists():
        return {}
    with open(META_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def ensure_kafka_topics(bootstrap: str = KAFKA_HOST_BOOTSTRAP) -> None:
    """Idempotently ensure raw transactions & fraud alerts topics exist before consumers attach."""
    try:
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import TopicAlreadyExistsError

        admin = KafkaAdminClient(
            bootstrap_servers=bootstrap,
            request_timeout_ms=4000,
            api_version_auto_timeout_ms=4000,
        )
        existing = set(admin.list_topics())
        to_create = []
        for t in (TOPIC_RAW, TOPIC_ALERTS):
            if t not in existing:
                to_create.append(NewTopic(name=t, num_partitions=4, replication_factor=1))
        if to_create:
            try:
                admin.create_topics(new_topics=to_create, validate_only=False)
            except TopicAlreadyExistsError:
                pass
        admin.close()
    except Exception:
        # Kafka also supports auto.create.topics.enable=true by default
        pass


# ── WebSocket Connection Manager ──
class ConnectionManager:
    def __init__(self) -> None:
        self.active: List[WebSocket] = []

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.active.append(ws)

    def disconnect(self, ws: WebSocket) -> None:
        if ws in self.active:
            self.active.remove(ws)

    async def broadcast(self, message: Dict[str, Any]) -> None:
        if not self.active:
            return
        dead: List[WebSocket] = []
        for ws in list(self.active):
            try:
                await ws.send_json(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


ws_manager = ConnectionManager()


# ── Live Phase 4B Orchestrator State ──
class Phase4BOrchestrator:
    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.loop: Optional[asyncio.AbstractEventLoop] = None

        self.terminals: Dict[str, str] = {
            "spark": "STOPPED",
            "consumer": "STOPPED",
            "producer": "STOPPED",
        }
        self.terminal_details: Dict[str, str] = {
            "spark": "Idle",
            "consumer": "Idle",
            "producer": "Idle",
        }
        self.terminal_logs: Dict[str, deque] = {
            "spark": deque(maxlen=400),
            "consumer": deque(maxlen=400),
            "producer": deque(maxlen=400),
        }

        self.procs: Dict[str, Optional[asyncio.subprocess.Process]] = {
            "spark": None,
            "consumer": None,
            "producer": None,
        }
        self.stopping = False
        self.spark_live_event = asyncio.Event()
        self.startup_task: Optional[asyncio.Task] = None

        # Internal FastAPI Kafka alert consumer thread
        self.kafka_thread: Optional[threading.Thread] = None
        self.kafka_stop_event = threading.Event()
        self.kafka_ready_event = threading.Event()

        # Live session alerts & telemetry
        self.live_session_started = False
        self.live_alerts: deque = deque(maxlen=500)
        self.alert_stats: Dict[str, Any] = self._fresh_alert_stats()
        self.simulated_txs: Dict[str, Dict[str, Any]] = {}

        # Batch CSV telemetry cache
        initial_rows = parse_batch_metrics_csv()
        self.historical_audit_batches: List[Dict[str, Any]] = list(initial_rows)
        self.live_batches: List[Dict[str, Any]] = []
        self.watcher_last_count: int = len(initial_rows)
        self.watcher_last_mtime: float = (
            BATCH_METRICS_PATH.stat().st_mtime if BATCH_METRICS_PATH.exists() else 0.0
        )

    @staticmethod
    def _fresh_alert_stats() -> Dict[str, Any]:
        return {
            "total_alerts": 0,
            "BLOCK": 0,
            "ALERT": 0,
            "REVIEW": 0,
            "true_frauds": 0,
            "cold_start_alerts": 0,
            "cold_start_true_frauds": 0,
            "flagged_usd": 0.0,
            "true_fraud_usd": 0.0,
        }

    def snapshot(self) -> Dict[str, Any]:
        return {
            "type": "init_snapshot",
            "terminals": dict(self.terminals),
            "terminal_details": dict(self.terminal_details),
            "logs": {k: list(v) for k, v in self.terminal_logs.items()},
            "live_session_started": self.live_session_started,
            "live_batches": list(self.live_batches),
            "historical_batches": list(self.historical_audit_batches),
            "live_alerts": list(self.live_alerts),
            "alert_stats": dict(self.alert_stats),
            "simulated_txs": list(self.simulated_txs.values())[-20:],
        }

    async def set_terminal_state(self, terminal: str, state: str, detail: str = "") -> None:
        self.terminals[terminal] = state
        if detail:
            self.terminal_details[terminal] = detail
        await ws_manager.broadcast({
            "type": "terminal_state",
            "terminal": terminal,
            "state": state,
            "detail": self.terminal_details[terminal],
            "terminals": dict(self.terminals),
        })

    async def append_log(self, terminal: str, line: str) -> None:
        ts = dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S")
        entry = {"ts": ts, "line": line}
        self.terminal_logs[terminal].append(entry)
        await ws_manager.broadcast({
            "type": "terminal_log",
            "terminal": terminal,
            "ts": ts,
            "line": line,
        })

    async def _kill_spark_in_container(self) -> None:
        """Ensure zero orphan stream_fraud_detector.py processes hold Spark worker cores."""
        try:
            proc = await asyncio.create_subprocess_exec(
                "docker", "exec", "payguard-jupyter", "pkill", "-f", "stream_fraud_detector.py",
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await asyncio.wait_for(proc.wait(), timeout=5.0)
        except Exception:
            pass

    async def _terminate_proc(self, key: str) -> None:
        proc = self.procs.get(key)
        if proc is None:
            return
        self.procs[key] = None
        if proc.returncode is None:
            try:
                proc.terminate()
                await asyncio.wait_for(proc.wait(), timeout=4.0)
            except asyncio.TimeoutError:
                try:
                    proc.kill()
                    await asyncio.wait_for(proc.wait(), timeout=2.0)
                except Exception:
                    pass
            except Exception:
                pass

    def _stop_kafka_thread(self) -> None:
        self.kafka_stop_event.set()
        if self.kafka_thread and self.kafka_thread.is_alive():
            self.kafka_thread.join(timeout=2.0)
        self.kafka_thread = None

    def _start_kafka_thread(self) -> None:
        self._stop_kafka_thread()
        self.kafka_stop_event = threading.Event()
        self.kafka_ready_event = threading.Event()
        self.kafka_thread = threading.Thread(
            target=self._kafka_alert_listener_worker,
            args=(self.kafka_stop_event, self.kafka_ready_event),
            daemon=True,
            name="payguard-ws-alert-consumer",
        )
        self.kafka_thread.start()

    def _kafka_alert_listener_worker(
        self, stop_event: threading.Event, ready_event: threading.Event
    ) -> None:
        """Background kafka-python consumer pushing structured JSON alerts over /ws/live."""
        consumer = None
        try:
            from kafka import KafkaConsumer

            consumer = KafkaConsumer(
                TOPIC_ALERTS,
                bootstrap_servers=KAFKA_HOST_BOOTSTRAP,
                auto_offset_reset="latest",
                enable_auto_commit=True,
                group_id=f"payguard-command-center-{uuid.uuid4().hex[:8]}",
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                request_timeout_ms=15000,
            )
            # Trigger partition assignment immediately so 'latest' offset is anchored now
            consumer.poll(timeout_ms=300)
            ready_event.set()

            while not stop_event.is_set():
                records = consumer.poll(timeout_ms=400)
                if not records:
                    continue
                for _tp, msgs in records.items():
                    for msg in msgs:
                        if stop_event.is_set():
                            break
                        alert = msg.value
                        if not isinstance(alert, dict):
                            continue
                        if self.loop:
                            asyncio.run_coroutine_threadsafe(
                                self._ingest_alert(alert), self.loop
                            )
        except Exception as exc:
            ready_event.set()
            if self.loop and not stop_event.is_set():
                asyncio.run_coroutine_threadsafe(
                    self.append_log("consumer", f"[ws-bridge] Kafka listener warning: {exc}"),
                    self.loop,
                )
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass

    async def _ingest_alert(self, alert: Dict[str, Any]) -> None:
        dec = str(alert.get("decision", "REVIEW")).upper()
        amt = abs(_to_float(alert.get("amount"), 0.0))
        is_fraud = _to_int(alert.get("is_fraud"), 0) == 1
        is_cs = _to_int(alert.get("is_unseen_store"), 0) == 1

        self.alert_stats["total_alerts"] += 1
        if dec in ("BLOCK", "ALERT", "REVIEW"):
            self.alert_stats[dec] += 1
        self.alert_stats["flagged_usd"] = round(self.alert_stats["flagged_usd"] + amt, 2)
        if is_fraud:
            self.alert_stats["true_frauds"] += 1
            self.alert_stats["true_fraud_usd"] = round(self.alert_stats["true_fraud_usd"] + amt, 2)
        if is_cs:
            self.alert_stats["cold_start_alerts"] += 1
            if is_fraud:
                self.alert_stats["cold_start_true_frauds"] += 1

        self.live_alerts.appendleft(alert)

        tx_id = str(alert.get("tx_id", ""))
        sim_match = None
        if tx_id in self.simulated_txs:
            self.simulated_txs[tx_id]["status"] = "ALERTED"
            self.simulated_txs[tx_id]["alert"] = alert
            self.simulated_txs[tx_id]["resolved_at_ms"] = int(time.time() * 1000)
            sim_match = self.simulated_txs[tx_id]

        await ws_manager.broadcast({
            "type": "fraud_alert",
            "alert": alert,
            "stats": dict(self.alert_stats),
            "sim_match": sim_match,
        })

    async def _stream_subprocess_output(
        self,
        terminal: str,
        proc: asyncio.subprocess.Process,
        on_line=None,
    ) -> int:
        assert proc.stdout is not None
        while True:
            raw = await proc.stdout.readline()
            if not raw:
                break
            line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
            if line:
                await self.append_log(terminal, line)
                if on_line is not None:
                    await on_line(line)
        rc = await proc.wait()
        return rc

    async def start_all(self, rate: float, max_per_gateway: int) -> Dict[str, Any]:
        async with self.lock:
            # Clean up any active run first
            await self._stop_unlocked(silent=True)

            self.stopping = False
            self.live_session_started = True
            self.spark_live_event = asyncio.Event()
            self.live_alerts.clear()
            self.live_batches = []
            self.alert_stats = self._fresh_alert_stats()
            for q in self.terminal_logs.values():
                q.clear()

            await ws_manager.broadcast({
                "type": "session_reset",
                "alert_stats": dict(self.alert_stats),
            })

            # Ensure Kafka topics exist before attaching consumers/Spark stream
            await asyncio.to_thread(ensure_kafka_topics, KAFKA_HOST_BOOTSTRAP)

            # 1. Start Terminal 2: Alert Consumer subprocess + internal FastAPI Kafka thread
            await self.set_terminal_state("consumer", "STARTING", "Connecting to localhost:29092...")
            self._start_kafka_thread()
            await asyncio.to_thread(self.kafka_ready_event.wait, 3.0)

            python_bin = resolve_python_executable()
            env = os.environ.copy()
            env["PYTHONUNBUFFERED"] = "1"

            consumer_proc = await asyncio.create_subprocess_exec(
                python_bin,
                "-u",
                str(STREAMING_DIR / "alert_consumer.py"),
                "--bootstrap",
                KAFKA_HOST_BOOTSTRAP,
                cwd=str(REPO_ROOT),
                env=env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            self.procs["consumer"] = consumer_proc
            asyncio.create_task(self._monitor_consumer(consumer_proc))

            # 2. Start Terminal 1: Spark Structured Streaming inside payguard-jupyter
            await self.set_terminal_state(
                "spark", "STARTING", "Launching Spark Structured Streaming & caching HDFS broadcast tables..."
            )
            await self.set_terminal_state(
                "producer", "STOPPED", "Waiting for Spark [LIVE] signal..."
            )

            spark_bash_cmd = (
                'export PATH="/opt/spark/bin:$PATH" && '
                'export PYTHONPATH="/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*.zip)" && '
                "spark-submit --master spark://spark-master:7077 "
                "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 "
                "--conf spark.jars.ivy=/tmp/.ivy2 "
                "/workspace/streaming/stream_fraud_detector.py"
            )
            spark_proc = await asyncio.create_subprocess_exec(
                "docker",
                "exec",
                "-i",
                "-e",
                "PYTHONUNBUFFERED=1",
                "payguard-jupyter",
                "bash",
                "-c",
                spark_bash_cmd,
                cwd=str(REPO_ROOT),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            self.procs["spark"] = spark_proc
            asyncio.create_task(self._monitor_spark(spark_proc))

            # 3. Background coordinator: wait for [LIVE] signal then auto-launch Terminal 3
            self.startup_task = asyncio.create_task(
                self._wait_for_spark_and_start_producer(rate, max_per_gateway)
            )

            return {
                "status": "starting",
                "python_executable": python_bin,
                "rate": rate,
                "max_per_gateway": max_per_gateway,
                "terminals": dict(self.terminals),
            }

    async def _monitor_consumer(self, proc: asyncio.subprocess.Process) -> None:
        async def on_line(line: str) -> None:
            if self.terminals["consumer"] == "STARTING":
                await self.set_terminal_state("consumer", "LIVE", f"Listening on {TOPIC_ALERTS}")

        # Flip to LIVE shortly after startup if process stays healthy
        async def delayed_live_check() -> None:
            await asyncio.sleep(1.0)
            if proc.returncode is None and self.terminals["consumer"] == "STARTING" and not self.stopping:
                await self.set_terminal_state("consumer", "LIVE", f"Listening on {TOPIC_ALERTS}")

        asyncio.create_task(delayed_live_check())
        rc = await self._stream_subprocess_output("consumer", proc, on_line=on_line)
        if self.procs.get("consumer") is proc:
            self.procs["consumer"] = None
        if self.stopping:
            await self.set_terminal_state("consumer", "STOPPED", "Stopped")
        elif rc == 0:
            await self.set_terminal_state("consumer", "COMPLETED", "Exited cleanly")
        else:
            await self.set_terminal_state("consumer", "ERROR", f"Exited with code {rc}")

    async def _monitor_spark(self, proc: asyncio.subprocess.Process) -> None:
        async def on_line(line: str) -> None:
            if "[LIVE] PayGuard Structured Streaming is ACTIVE" in line:
                self.spark_live_event.set()
                await self.set_terminal_state(
                    "spark", "LIVE", "Active (5s ML scoring + 10s windowed gateway monitor)"
                )

        rc = await self._stream_subprocess_output("spark", proc, on_line=on_line)
        if self.procs.get("spark") is proc:
            self.procs["spark"] = None
        if self.stopping:
            await self.set_terminal_state("spark", "STOPPED", "Stopped cleanly")
        elif rc == 0:
            await self.set_terminal_state("spark", "COMPLETED", "Completed")
        else:
            await self.set_terminal_state("spark", "ERROR", f"Spark exited (code {rc})")

    async def _wait_for_spark_and_start_producer(self, rate: float, max_per_gateway: int) -> None:
        spark_proc = self.procs.get("spark")
        timeout_sec = 180.0
        start_ts = time.monotonic()

        while not self.spark_live_event.is_set():
            if self.stopping:
                return
            if spark_proc is not None and spark_proc.returncode is not None:
                await self.append_log(
                    "spark",
                    f"[orchestrator] ERROR: Spark exited prematurely (code {spark_proc.returncode}) before reaching [LIVE]. Aborting Terminal 3 launch.",
                )
                await self.set_terminal_state("producer", "ERROR", "Aborted (Spark failed to start)")
                return
            if time.monotonic() - start_ts > timeout_sec:
                await self.append_log(
                    "spark",
                    f"[orchestrator] ERROR: Timed out after {int(timeout_sec)}s waiting for '[LIVE] PayGuard Structured Streaming is ACTIVE'.",
                )
                await self.set_terminal_state("spark", "ERROR", "Startup timeout")
                await self.set_terminal_state("producer", "ERROR", "Aborted (Spark timeout)")
                return
            await asyncio.sleep(0.25)

        if self.stopping:
            return

        await self._launch_producer_unlocked(rate, max_per_gateway)

    async def _launch_producer_unlocked(self, rate: float, max_per_gateway: int) -> None:
        await self._terminate_proc("producer")
        python_bin = resolve_python_executable()
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"

        await self.set_terminal_state(
            "producer",
            "STARTING",
            f"Starting 5 gateways ({rate:.0f} tx/s/gw, max={max_per_gateway}/gw)...",
        )
        await self.append_log(
            "producer",
            f"[orchestrator] Launching producer_multi_store.py (--rate {rate} --max-per-gateway {max_per_gateway}) via {python_bin}",
        )

        producer_proc = await asyncio.create_subprocess_exec(
            python_bin,
            "-u",
            str(STREAMING_DIR / "producer_multi_store.py"),
            "--bootstrap",
            KAFKA_HOST_BOOTSTRAP,
            "--data-dir",
            str(REPLAY_DATA_DIR),
            "--rate",
            str(rate),
            "--max-per-gateway",
            str(max_per_gateway),
            cwd=str(REPO_ROOT),
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        self.procs["producer"] = producer_proc
        await self.set_terminal_state(
            "producer",
            "LIVE",
            f"Streaming 5 gateways (~{rate * 5:.0f} total tx/s)",
        )
        asyncio.create_task(self._monitor_producer(producer_proc))

    async def _monitor_producer(self, proc: asyncio.subprocess.Process) -> None:
        rc = await self._stream_subprocess_output("producer", proc)
        if self.procs.get("producer") is proc:
            self.procs["producer"] = None
        if self.stopping:
            await self.set_terminal_state("producer", "STOPPED", "Stopped")
        elif rc == 0:
            await self.set_terminal_state("producer", "COMPLETED", "Replay complete")
        else:
            await self.set_terminal_state("producer", "ERROR", f"Exited with code {rc}")

    async def replay_producer(self, rate: float, max_per_gateway: int) -> Dict[str, Any]:
        async with self.lock:
            if self.terminals["spark"] != "LIVE":
                raise HTTPException(
                    status_code=400,
                    detail="Spark Detector (Terminal 1) is not LIVE. Click 'Start Phase 4B' first.",
                )
            if self.terminals["producer"] in ("STARTING", "LIVE"):
                await self._terminate_proc("producer")
            await self.append_log("producer", "────────────────────────────────────────────────────────")
            await self._launch_producer_unlocked(rate, max_per_gateway)
            return {
                "status": "replaying",
                "rate": rate,
                "max_per_gateway": max_per_gateway,
                "terminals": dict(self.terminals),
            }

    async def stop_all(self) -> Dict[str, Any]:
        async with self.lock:
            await self._stop_unlocked(silent=False)
            return {"status": "stopped", "terminals": dict(self.terminals)}

    async def _stop_unlocked(self, silent: bool = False) -> None:
        self.stopping = True
        if self.startup_task and not self.startup_task.done():
            self.startup_task.cancel()
            try:
                await self.startup_task
            except asyncio.CancelledError:
                pass
        self.startup_task = None

        await asyncio.gather(
            self._terminate_proc("producer"),
            self._terminate_proc("consumer"),
            self._terminate_proc("spark"),
        )
        await self._kill_spark_in_container()
        await asyncio.to_thread(self._stop_kafka_thread)

        for t in ("spark", "consumer", "producer"):
            await self.set_terminal_state(t, "STOPPED", "Idle")
            if not silent:
                await self.append_log(t, "[orchestrator] Process stopped cleanly.")

    async def batch_watcher_loop(self) -> None:
        """Tails outputs/phase4b_batch_metrics.csv in real time every 0.5s."""
        while True:
            try:
                if BATCH_METRICS_PATH.exists():
                    st = BATCH_METRICS_PATH.stat()
                    if st.st_mtime != self.watcher_last_mtime:
                        self.watcher_last_mtime = st.st_mtime
                        rows = parse_batch_metrics_csv(BATCH_METRICS_PATH)

                        if len(rows) < self.watcher_last_count:
                            # File was reset by stream_fraud_detector.py on startup
                            self.watcher_last_count = 0
                            self.live_batches = []
                            await ws_manager.broadcast({"type": "batches_reset"})

                        if len(rows) > self.watcher_last_count:
                            new_rows = rows[self.watcher_last_count :]
                            self.watcher_last_count = len(rows)
                            self.live_batches = rows
                            self.historical_audit_batches = rows

                            # Check any pending SIM-* transactions that completed a micro-batch without alert
                            now_ms = int(time.time() * 1000)
                            approved_sims = []
                            for sim in self.simulated_txs.values():
                                if (
                                    sim.get("status") == "PENDING"
                                    and now_ms - sim.get("ingested_at_ms", now_ms) >= 5200
                                ):
                                    sim["status"] = "APPROVED_CLEAN"
                                    sim["resolved_at_ms"] = now_ms
                                    approved_sims.append(sim)

                            for batch in new_rows:
                                await ws_manager.broadcast({
                                    "type": "batch_metric",
                                    "batch": batch,
                                    "batches": rows,
                                    "approved_sims": approved_sims,
                                })
            except asyncio.CancelledError:
                break
            except Exception:
                pass
            await asyncio.sleep(0.5)


orchestrator = Phase4BOrchestrator()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    orchestrator.loop = asyncio.get_running_loop()
    watcher_task = asyncio.create_task(orchestrator.batch_watcher_loop())
    try:
        yield
    finally:
        watcher_task.cancel()
        try:
            await watcher_task
        except asyncio.CancelledError:
            pass
        await orchestrator.stop_all()


app = FastAPI(
    title="PayGuard End-to-End Defense Command Center API",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount outputs/ statically so all 9 PNG charts render at full resolution
OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)
app.mount("/static/outputs", StaticFiles(directory=str(OUTPUTS_DIR)), name="outputs")


# ── 1. Cluster Health & Control ──
async def inspect_cluster_containers() -> List[Dict[str, Any]]:
    status_map: Dict[str, Dict[str, Any]] = {}
    try:
        proc = await asyncio.create_subprocess_exec(
            "docker",
            "ps",
            "-a",
            "--format",
            "{{.Names}}\t{{.State}}\t{{.Status}}",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=5.0)
        if proc.returncode == 0:
            for line in out.decode("utf-8", errors="replace").splitlines():
                parts = line.split("\t")
                if len(parts) >= 3:
                    name, state, status_text = parts[0].strip(), parts[1].strip(), parts[2].strip()
                    status_map[name] = {
                        "name": name,
                        "running": state.lower() == "running",
                        "state": state,
                        "status": status_text,
                    }
    except Exception as exc:
        return [
            {"name": c, "running": False, "state": "error", "status": str(exc)}
            for c in REQUIRED_CONTAINERS
        ]

    results = []
    for name in REQUIRED_CONTAINERS:
        if name in status_map:
            results.append(status_map[name])
        else:
            results.append({
                "name": name,
                "running": False,
                "state": "missing",
                "status": "Not created",
            })
    return results


@app.get("/api/health")
async def get_health() -> Dict[str, Any]:
    containers = await inspect_cluster_containers()
    running_count = sum(1 for c in containers if c["running"])

    replay_files = sorted(REPLAY_DATA_DIR.glob("*.jsonl")) if REPLAY_DATA_DIR.exists() else []
    replay_info = [
        {
            "name": fp.name,
            "size_mb": round(fp.stat().st_size / (1024 * 1024), 2),
        }
        for fp in replay_files
    ]
    meta = read_best_model_metadata()

    return {
        "status": "ok",
        "repo_root": str(REPO_ROOT),
        "python_executable": resolve_python_executable(),
        "cluster": {
            "all_running": running_count == len(REQUIRED_CONTAINERS),
            "running_count": running_count,
            "total_required": len(REQUIRED_CONTAINERS),
            "containers": containers,
        },
        "replay_data": {
            "ready": len(replay_info) >= 5,
            "directory": str(REPLAY_DATA_DIR.relative_to(REPO_ROOT)),
            "file_count": len(replay_info),
            "files": replay_info,
        },
        "model_metadata": meta,
        "terminals": dict(orchestrator.terminals),
        "terminal_details": dict(orchestrator.terminal_details),
    }


@app.post("/api/cluster/up")
async def cluster_up() -> Dict[str, Any]:
    containers = await inspect_cluster_containers()
    if all(c["running"] for c in containers):
        return {
            "status": "already_running",
            "message": "All 9 PayGuard Docker containers are already running.",
            "health": await get_health(),
        }

    # If the 2.4 GB raw CSV is present locally, run full `docker compose up -d`;
    # otherwise start the 9 persistent cluster services without triggering a 2.4 GB Box download.
    full_csv = RAW_DATA_DIR / "credit_card_transactions-ibm_v2.csv"
    cmd = ["docker", "compose", "up", "-d"]
    if not full_csv.exists():
        cmd.extend([
            "namenode",
            "datanode",
            "resourcemanager",
            "nodemanager",
            "spark-master",
            "spark-worker-1",
            "spark-worker-2",
            "jupyter",
            "kafka",
        ])

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=str(REPO_ROOT),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    out, _ = await proc.communicate()
    output_text = out.decode("utf-8", errors="replace")

    if proc.returncode != 0:
        raise HTTPException(
            status_code=500,
            detail=f"docker compose up -d failed (exit {proc.returncode}): {output_text[-800:]}",
        )

    return {
        "status": "started",
        "command": " ".join(cmd),
        "output": output_text[-1500:],
        "health": await get_health(),
    }


# ── 2. Phase 4B 3-Terminal Orchestration Endpoints ──
@app.post("/api/phase4b/start")
async def start_phase4b(req: Phase4BRunRequest) -> Dict[str, Any]:
    containers = await inspect_cluster_containers()
    missing = [c["name"] for c in containers if not c["running"] and c["name"] in (
        "payguard-namenode", "payguard-datanode", "payguard-spark-master",
        "payguard-spark-worker-1", "payguard-spark-worker-2", "payguard-jupyter", "payguard-kafka"
    )]
    if missing:
        raise HTTPException(
            status_code=400,
            detail=f"Required containers are not running: {', '.join(missing)}. Start the Docker cluster first.",
        )
    return await orchestrator.start_all(rate=req.rate, max_per_gateway=req.max_per_gateway)


@app.post("/api/phase4b/replay")
async def replay_phase4b(req: Phase4BRunRequest) -> Dict[str, Any]:
    return await orchestrator.replay_producer(rate=req.rate, max_per_gateway=req.max_per_gateway)


@app.post("/api/phase4b/stop")
async def stop_phase4b() -> Dict[str, Any]:
    return await orchestrator.stop_all()


# ── 3. Interactive Synthetic Transaction Simulator ──
def _publish_single_tx(bootstrap: str, key: str, payload: Dict[str, Any]) -> None:
    from kafka import KafkaProducer

    ensure_kafka_topics(bootstrap)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        request_timeout_ms=6000,
    )
    future = producer.send(TOPIC_RAW, key=key, value=payload)
    future.get(timeout=6.0)
    producer.flush(timeout=4.0)
    producer.close()


@app.post("/api/simulate-tx")
async def simulate_transaction(req: SimulateTxRequest) -> Dict[str, Any]:
    now_utc = dt.datetime.now(dt.timezone.utc)
    ingested_ms = int(time.time() * 1000)
    tx_id = f"SIM-{uuid.uuid4().hex[:6].upper()}"

    is_online = 1 if req.use_chip.strip().lower().startswith("online") else 0
    merchant_city = "ONLINE" if is_online == 1 else (req.merchant_city.strip() or "Columbus")
    merchant_state = "ONLINE" if is_online == 1 else (req.merchant_state.strip() or "OH")
    merchant_zip = "ONLINE" if is_online == 1 else (req.merchant_zip.strip() or "UNKNOWN")
    errors_clean = req.errors.strip() or "No Error"
    has_error = 0 if errors_clean == "No Error" else 1
    store_group = req.store_group or ("gateway_cold_start" if req.is_unseen_store == 1 else "gateway_1")

    # Spark dayofweek convention: 1=Sunday .. 7=Saturday
    py_weekday = now_utc.weekday()  # 0=Mon..6=Sun
    spark_dow = 1 if py_weekday == 6 else py_weekday + 2
    is_weekend = 1 if spark_dow in (1, 7) else 0

    event_ts = now_utc.replace(hour=req.hour, second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")

    # Exact TX_SCHEMA match required by streaming/stream_fraud_detector.py
    tx_payload: Dict[str, Any] = {
        "tx_id": tx_id,
        "ingested_at_ms": ingested_ms,
        "user_id": int(req.user_id),
        "card_id": int(req.card_id),
        "event_timestamp": event_ts,
        "year": int(now_utc.year),
        "month": int(now_utc.month),
        "day": int(now_utc.day),
        "hour": int(req.hour),
        "day_of_week": int(spark_dow),
        "is_weekend": int(is_weekend),
        "amount": round(float(req.amount), 2),
        "is_refund": 1 if float(req.amount) < 0 else 0,
        "use_chip": req.use_chip,
        "is_online": int(is_online),
        "merchant_id": str(req.merchant_id),
        "merchant_city": merchant_city,
        "merchant_state": merchant_state,
        "merchant_zip": merchant_zip,
        "mcc": str(req.mcc).zfill(4),
        "mcc_description": req.mcc_description,
        "errors": errors_clean,
        "has_error": int(has_error),
        "is_fraud": int(req.is_fraud),
        "is_unseen_store": int(req.is_unseen_store),
        "store_group": store_group,
    }

    try:
        await asyncio.to_thread(
            _publish_single_tx,
            KAFKA_HOST_BOOTSTRAP,
            str(tx_payload["merchant_id"]),
            tx_payload,
        )
    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to publish synthetic transaction to Kafka ({KAFKA_HOST_BOOTSTRAP}): {exc}",
        )

    sim_record = {
        "tx_id": tx_id,
        "preset_name": req.preset_name or "Custom Synthetic Transaction",
        "ingested_at_ms": ingested_ms,
        "status": "PENDING",
        "payload": tx_payload,
        "alert": None,
    }
    orchestrator.simulated_txs[tx_id] = sim_record
    await orchestrator.append_log(
        "producer",
        f"[SIM-INJECT] Published {tx_id} -> {TOPIC_RAW} | ${tx_payload['amount']:.2f} | "
        f"{tx_payload['use_chip']} | MCC {tx_payload['mcc']} | state={tx_payload['merchant_state']} | "
        f"cold_start={tx_payload['is_unseen_store']}",
    )
    await ws_manager.broadcast({"type": "sim_injected", "sim": sim_record})
    return {"status": "injected", "tx_id": tx_id, "sim": sim_record}


# ── 4. Phase 1–4B Structured Analytics Endpoint ──
def _read_csv_rows(filename: str) -> List[Dict[str, str]]:
    path = OUTPUTS_DIR / filename
    if not path.exists():
        return []
    with open(path, "r", encoding="utf-8") as f:
        return list(csv.DictReader(f))


@app.get("/api/analytics/all")
async def get_all_analytics() -> Dict[str, Any]:
    meta = read_best_model_metadata()

    # Phase 3 Benchmark Results
    phase3_benchmarks = []
    for r in _read_csv_rows("phase3_benchmark_results.csv"):
        phase3_benchmarks.append({
            "engine": r.get("engine", ""),
            "scale_label": r.get("scale_label", ""),
            "rows": _to_int(r.get("rows")),
            "elapsed_sec": _to_float(r.get("elapsed_sec")),
            "notes": r.get("notes", ""),
        })

    # Phase 4A Model Comparison
    phase4a_models = []
    for r in _read_csv_rows("phase4a_model_comparison.csv"):
        model_name = r.get("model", "")
        phase4a_models.append({
            "model": model_name,
            "is_best": model_name == meta.get("best_model_name"),
            "train_sec": _to_float(r.get("train_sec")),
            "val_eval_sec": _to_float(r.get("val_eval_sec")),
            "val_pr_auc": _to_float(r.get("val_pr_auc")),
            "val_card_present_pr_auc": _to_float(r.get("val_card_present_pr_auc")),
            "val_roc_auc": _to_float(r.get("val_roc_auc")),
        })

    # Phase 4A Feature Importances
    phase4a_features = []
    for idx, r in enumerate(_read_csv_rows("phase4a_feature_importances.csv"), start=1):
        imp = _to_float(r.get("importance"))
        phase4a_features.append({
            "rank": idx,
            "feature": r.get("feature", ""),
            "importance": imp,
            "importance_pct": round(imp * 100.0, 2),
        })

    # Phase 4A Decision Threshold Sweep (0.10 .. 0.95)
    phase4a_thresholds = []
    for r in _read_csv_rows("phase4a_threshold_sweep.csv"):
        phase4a_thresholds.append({
            "threshold": round(_to_float(r.get("threshold")), 2),
            "TP": _to_int(r.get("TP")),
            "FP": _to_int(r.get("FP")),
            "FN": _to_int(r.get("FN")),
            "precision": _to_float(r.get("precision")),
            "recall": _to_float(r.get("recall")),
            "f1": _to_float(r.get("f1")),
            "fpr_pct": _to_float(r.get("fpr_pct")),
            "fraud_usd_caught_pct": _to_float(r.get("fraud_usd_caught_pct")),
        })

    # Phase 4A Test Stream & Cold-Start Evaluation Report
    phase4a_cold_start = []
    for r in _read_csv_rows("phase4a_test_cold_start_report.csv"):
        phase4a_cold_start.append({
            "slice": r.get("Slice", ""),
            "rows": _to_int(r.get("Rows")),
            "frauds": _to_int(r.get("Frauds")),
            "pr_auc": _to_float(r.get("PR-AUC")),
            "roc_auc": _to_float(r.get("ROC-AUC")),
            "precision": _to_float(r.get("Precision")),
            "recall": _to_float(r.get("Recall")),
            "f1": _to_float(r.get("F1")),
            "fpr_pct": _to_float(r.get("FPR (%)")),
            "fraud_usd_caught_pct": _to_float(r.get("Fraud $ Caught (%)")),
            "fraud_usd_prevented": _to_float(r.get("Fraud $ Prevented")),
        })

    # Phase 4B Streaming Audit Summary
    phase4b_summary = []
    for r in _read_csv_rows("phase4b_streaming_summary.csv"):
        phase4b_summary.append({
            "is_unseen_store": _to_int(r.get("is_unseen_store")),
            "segment": r.get("segment", ""),
            "events_scored": _to_int(r.get("events_scored")),
            "actual_frauds": _to_int(r.get("actual_frauds")),
            "tp_alert": _to_int(r.get("tp_alert")),
            "tp_tiered": _to_int(r.get("tp_tiered")),
            "fp_tiered": _to_int(r.get("fp_tiered")),
            "fn_tiered": _to_int(r.get("fn_tiered")),
            "avg_latency_ms": _to_float(r.get("avg_latency_ms")),
            "p95_latency_ms": _to_float(r.get("p95_latency_ms")),
            "fraud_usd_flagged": _to_float(r.get("fraud_usd_flagged")),
            "tiered_precision": _to_float(r.get("tiered_precision")),
            "tiered_recall": _to_float(r.get("tiered_recall")),
        })

    # Phase 4B Micro-Batch Metrics (fallback to cached historical snapshot if file is mid-reset)
    disk_batches = parse_batch_metrics_csv(BATCH_METRICS_PATH)
    phase4b_batches = disk_batches if disk_batches else orchestrator.historical_audit_batches

    charts = []
    for item in CHART_MANIFEST:
        fp = OUTPUTS_DIR / item["filename"]
        charts.append({
            **item,
            "url": f"/static/outputs/{item['filename']}",
            "exists": fp.exists(),
            "size_kb": round(fp.stat().st_size / 1024, 1) if fp.exists() else 0,
        })

    return {
        "best_model_metadata": meta,
        "phase3_benchmark_results": phase3_benchmarks,
        "phase4a_model_comparison": phase4a_models,
        "phase4a_feature_importances": phase4a_features,
        "phase4a_threshold_sweep": phase4a_thresholds,
        "phase4a_test_cold_start_report": phase4a_cold_start,
        "phase4b_streaming_summary": phase4b_summary,
        "phase4b_batch_metrics": phase4b_batches,
        "charts": charts,
    }


# ── 5. Live WebSocket Stream ──
@app.websocket("/ws/live")
async def websocket_live(ws: WebSocket) -> None:
    await ws_manager.connect(ws)
    try:
        await ws.send_json(orchestrator.snapshot())
        while True:
            msg = await ws.receive_text()
            if msg == "ping":
                await ws.send_json({"type": "pong"})
    except WebSocketDisconnect:
        ws_manager.disconnect(ws)
    except Exception:
        ws_manager.disconnect(ws)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8000")),
        reload=False,
    )
