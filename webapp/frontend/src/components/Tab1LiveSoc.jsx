import React, { useMemo, useState } from 'react'
import {
  Play,
  RotateCcw,
  Square,
  Zap,
  ShieldAlert,
  Activity,
  Gauge,
  DollarSign,
  Store,
  Search,
  Send,
  Sparkles,
  CheckCircle2,
  Loader2,
  AlertTriangle,
  SlidersHorizontal,
} from 'lucide-react'
import {
  ResponsiveContainer,
  AreaChart,
  Area,
  LineChart,
  Line,
  CartesianGrid,
  XAxis,
  YAxis,
  Tooltip,
  Legend,
} from 'recharts'
import TerminalPanel, { StatusPill } from './TerminalPanel'

const SIM_PRESETS = [
  {
    id: 'preset-electronics-cold-start',
    label: 'Online Electronics Cold-Start Attack — $1,850, MCC 5732',
    shortTag: 'Attack #1 · Cold-Start CNP',
    tone: 'border-red-500/40 hover:border-red-400 bg-red-950/20 text-red-200',
    values: {
      preset_name: 'Online Electronics Cold-Start Attack — $1,850, MCC 5732',
      user_id: 1317,
      card_id: 0,
      amount: 1850.0,
      use_chip: 'Online Transaction',
      merchant_id: '-7612125958779127065',
      merchant_city: 'ONLINE',
      merchant_state: 'ONLINE',
      merchant_zip: 'ONLINE',
      mcc: '5732',
      mcc_description: 'Electronics Stores',
      errors: 'Bad CVV',
      hour: 3,
      is_unseen_store: 1,
      is_fraud: 1,
    },
  },
  {
    id: 'preset-foreign-italy',
    label: 'Foreign Chip Anomaly — Italy',
    shortTag: 'Attack #2 · Foreign Geo',
    tone: 'border-amber-500/40 hover:border-amber-400 bg-amber-950/20 text-amber-200',
    values: {
      preset_name: 'Foreign Chip Anomaly — Italy',
      user_id: 1520,
      card_id: 2,
      amount: 52.58,
      use_chip: 'Chip Transaction',
      merchant_id: '-5674292871952204677',
      merchant_city: 'Rome',
      merchant_state: 'Italy',
      merchant_zip: 'UNKNOWN',
      mcc: '5733',
      mcc_description: 'Music Stores, Musical Instruments, Piano Sheet Music',
      errors: 'No Error',
      hour: 12,
      is_unseen_store: 1,
      is_fraud: 1,
    },
  },
  {
    id: 'preset-local-grocery',
    label: 'Normal Local Grocery Swipe — $24',
    shortTag: 'Control · Legit Known Store',
    tone: 'border-emerald-500/40 hover:border-emerald-400 bg-emerald-950/20 text-emerald-200',
    values: {
      preset_name: 'Normal Local Grocery Swipe — $24',
      user_id: 841,
      card_id: 2,
      amount: 24.0,
      use_chip: 'Swipe Transaction',
      merchant_id: '5901051046357996347',
      merchant_city: 'Columbus',
      merchant_state: 'OH',
      merchant_zip: '43228',
      mcc: '5411',
      mcc_description: 'Grocery Stores, Supermarkets',
      errors: 'No Error',
      hour: 14,
      is_unseen_store: 0,
      is_fraud: 0,
    },
  },
]

const REPLAY_PRESETS = [
  { label: 'Fast Demo: 1,000/gw (5K tx)', rate: 60, max: 1000 },
  { label: 'Full: 4,000/gw (20K tx)', rate: 60, max: 4000 },
  { label: 'Quick Verify: 200/gw (1K tx)', rate: 80, max: 200 },
]

export default function Tab1LiveSoc({
  clusterReady,
  onStartCluster,
  clusterStarting,
  terminals,
  logs,
  onClearTerminal,
  liveSessionStarted,
  liveBatches,
  historicalBatches,
  liveAlerts,
  alertStats,
  simulatedTxs,
  onStartPhase4B,
  onReplayProducer,
  onStopPhase4B,
  onSimulateTx,
  onSelectAlert,
  actionBusy,
  actionError,
}) {
  // Orchestration Rate & Max-Per-Gateway Controls
  const [rate, setRate] = useState(60)
  const [maxPerGateway, setMaxPerGateway] = useState(1000)
  const [showBaselinePreview, setShowBaselinePreview] = useState(false)

  // SOC Feed Filters
  const [tierFilter, setTierFilter] = useState('ALL')
  const [coldStartOnly, setColdStartOnly] = useState(false)
  const [trueFraudOnly, setTrueFraudOnly] = useState(false)
  const [searchQuery, setSearchQuery] = useState('')

  // Simulator Form State
  const [simForm, setSimForm] = useState(SIM_PRESETS[0].values)
  const [simBusy, setSimBusy] = useState(false)

  const activeBatches =
    liveSessionStarted || !showBaselinePreview ? liveBatches : historicalBatches

  // Compute Real-Time KPI metrics from active micro-batches + alert stream
  const kpis = useMemo(() => {
    const totalEvents = activeBatches.reduce((s, b) => s + Number(b.batch_rows || 0), 0)
    const latestBatch = activeBatches[activeBatches.length - 1]
    const liveTps = latestBatch ? Number(latestBatch.throughput_tps || 0) : 0

    let weightedAvgLat = 0
    let maxOrLatestP95 = 0
    let csRows = 0
    let csBatchAlerts = 0
    let batchTp = 0
    let batchFn = 0

    if (totalEvents > 0) {
      const latSum = activeBatches.reduce(
        (s, b) => s + Number(b.avg_latency_ms || 0) * Number(b.batch_rows || 0),
        0
      )
      weightedAvgLat = latSum / totalEvents
      const p95Sum = activeBatches.reduce(
        (s, b) => s + Number(b.p95_latency_ms || 0) * Number(b.batch_rows || 0),
        0
      )
      maxOrLatestP95 = p95Sum / totalEvents
      csRows = activeBatches.reduce((s, b) => s + Number(b.cold_start_rows || 0), 0)
      csBatchAlerts = activeBatches.reduce((s, b) => s + Number(b.cold_start_alerts || 0), 0)
      batchTp = activeBatches.reduce((s, b) => s + Number(b.tp || 0), 0)
      batchFn = activeBatches.reduce((s, b) => s + Number(b.fn || 0), 0)
    }

    return {
      totalEvents,
      batchCount: activeBatches.length,
      liveTps,
      avgLatency: weightedAvgLat,
      p95Latency: maxOrLatestP95,
      csRows,
      csBatchAlerts,
      batchRecallPct: batchTp + batchFn > 0 ? (batchTp / (batchTp + batchFn)) * 100 : null,
    }
  }, [activeBatches])

  const filteredAlerts = useMemo(() => {
    const q = searchQuery.trim().toLowerCase()
    return liveAlerts.filter((a) => {
      const dec = (a.decision || '').toUpperCase()
      if (tierFilter !== 'ALL' && dec !== tierFilter) return false
      if (coldStartOnly && Number(a.is_unseen_store) !== 1) return false
      if (trueFraudOnly && Number(a.is_fraud) !== 1) return false
      if (q) {
        const hay = `${a.tx_id || ''} ${a.store_name || ''} ${a.store_display_name || ''} ${a.mcc || ''} ${
          a.mcc_description || ''
        } ${a.merchant_state || ''}`.toLowerCase()
        if (!hay.includes(q)) return false
      }
      return true
    })
  }, [liveAlerts, tierFilter, coldStartOnly, trueFraudOnly, searchQuery])

  const sparkIsLive = terminals.spark === 'LIVE'
  const anyRunning =
    terminals.spark === 'LIVE' ||
    terminals.spark === 'STARTING' ||
    terminals.consumer === 'LIVE' ||
    terminals.producer === 'LIVE'

  const handleApplyPreset = (preset) => {
    setSimForm({ ...preset.values })
  }

  const handleInjectSubmit = async (e) => {
    e.preventDefault()
    setSimBusy(true)
    try {
      await onSimulateTx(simForm)
    } finally {
      setSimBusy(false)
    }
  }

  const latestSim = simulatedTxs[simulatedTxs.length - 1] || null

  return (
    <div className="space-y-4">
      {/* Cluster Stopped Warning Banner */}
      {!clusterReady && (
        <div
          id="cluster-stopped-banner"
          className="rounded-xl border border-amber-500/40 bg-amber-950/30 px-4 py-3 flex flex-wrap items-center justify-between gap-3"
        >
          <div className="flex items-center gap-3">
            <AlertTriangle className="w-5 h-5 text-amber-400 shrink-0" />
            <div className="text-xs md:text-sm text-amber-100">
              <span className="font-bold">Docker Cluster Containers Offline:</span> Start all 9 Hadoop/Spark/Kafka
              containers before launching the Phase 4B streaming detector.
            </div>
          </div>
          <button
            id="tab1-cluster-up-btn"
            type="button"
            disabled={clusterStarting}
            onClick={onStartCluster}
            className="px-3.5 py-1.5 rounded-lg bg-amber-500 hover:bg-amber-400 disabled:opacity-50 text-slate-950 font-bold text-xs flex items-center gap-1.5"
          >
            {clusterStarting ? <Loader2 className="w-4 h-4 animate-spin" /> : <Play className="w-4 h-4" />}
            {clusterStarting ? 'Starting Docker Cluster...' : 'docker compose up -d'}
          </button>
        </div>
      )}

      {/* 1. Orchestration Control Bar */}
      <section id="phase4b-orchestration-bar" className="soc-panel rounded-xl p-4 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-3">
          {/* Primary Action Buttons */}
          <div className="flex flex-wrap items-center gap-2.5">
            <button
              id="btn-start-phase4b"
              type="button"
              disabled={actionBusy || !clusterReady}
              onClick={() => onStartPhase4B(rate, maxPerGateway)}
              className="px-4 py-2 rounded-lg bg-emerald-500 hover:bg-emerald-400 disabled:opacity-40 disabled:cursor-not-allowed text-slate-950 font-bold text-xs md:text-sm flex items-center gap-2 shadow-lg shadow-emerald-950/50 transition-all"
            >
              {actionBusy === 'start' ? (
                <Loader2 className="w-4 h-4 animate-spin" />
              ) : (
                <Play className="w-4 h-4 fill-current" />
              )}
              Start Phase 4B (All 3 Terminals)
            </button>

            <button
              id="btn-replay-producer"
              type="button"
              disabled={actionBusy || !sparkIsLive}
              onClick={() => onReplayProducer(rate, maxPerGateway)}
              title={sparkIsLive ? 'Re-run Multi-Gateway Producer against warm Spark stream' : 'Requires Spark Detector LIVE'}
              className="px-3.5 py-2 rounded-lg bg-cyan-500/20 hover:bg-cyan-500/30 disabled:opacity-40 disabled:cursor-not-allowed text-cyan-200 border border-cyan-500/40 font-semibold text-xs md:text-sm flex items-center gap-1.5 transition-all"
            >
              {actionBusy === 'replay' ? (
                <Loader2 className="w-4 h-4 animate-spin" />
              ) : (
                <RotateCcw className="w-4 h-4" />
              )}
              Replay Producer
            </button>

            <button
              id="btn-stop-phase4b"
              type="button"
              disabled={actionBusy || !anyRunning}
              onClick={onStopPhase4B}
              className="px-3.5 py-2 rounded-lg bg-rose-500/20 hover:bg-rose-500/30 disabled:opacity-40 disabled:cursor-not-allowed text-rose-200 border border-rose-500/40 font-semibold text-xs md:text-sm flex items-center gap-1.5 transition-all"
            >
              {actionBusy === 'stop' ? (
                <Loader2 className="w-4 h-4 animate-spin" />
              ) : (
                <Square className="w-4 h-4 fill-current" />
              )}
              Stop All
            </button>
          </div>

          {/* 3 Terminal Status Pills */}
          <div className="flex flex-wrap items-center gap-2">
            <StatusPill label="Spark" state={terminals.spark} />
            <StatusPill label="Alert Consumer" state={terminals.consumer} />
            <StatusPill label="Producer" state={terminals.producer} />
          </div>
        </div>

        {/* Rate & Max-Per-Gateway Selector Row */}
        <div className="pt-2.5 border-t border-slate-800/80 flex flex-wrap items-center justify-between gap-3 text-xs">
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-slate-400 font-medium flex items-center gap-1.5">
              <SlidersHorizontal className="w-3.5 h-3.5 text-cyan-400" />
              Replay Preset:
            </span>
            {REPLAY_PRESETS.map((p) => {
              const active = Number(maxPerGateway) === p.max && Number(rate) === p.rate
              return (
                <button
                  key={p.label}
                  type="button"
                  onClick={() => {
                    setRate(p.rate)
                    setMaxPerGateway(p.max)
                  }}
                  className={`px-2.5 py-1 rounded-md font-mono border transition-colors ${
                    active
                      ? 'bg-cyan-500/20 text-cyan-200 border-cyan-500/50 font-semibold'
                      : 'bg-slate-900/80 text-slate-300 border-slate-700 hover:border-slate-500'
                  }`}
                >
                  {p.label}
                </button>
              )
            })}
          </div>

          <div className="flex flex-wrap items-center gap-3">
            <label className="flex items-center gap-1.5 text-slate-300">
              <span>Rate/GW (tx/s):</span>
              <input
                id="input-producer-rate"
                type="number"
                min={5}
                max={1000}
                value={rate}
                onChange={(e) => setRate(Math.max(1, Number(e.target.value || 60)))}
                className="w-20 px-2 py-1 rounded bg-slate-950 border border-slate-700 font-mono text-white text-right"
              />
              <span className="text-slate-400 font-mono projector-hide">(= {rate * 5} tx/s total)</span>
            </label>

            <label className="flex items-center gap-1.5 text-slate-300">
              <span>Max/GW:</span>
              <input
                id="input-producer-max-gw"
                type="number"
                min={50}
                max={50000}
                step={100}
                value={maxPerGateway}
                onChange={(e) => setMaxPerGateway(Math.max(0, Number(e.target.value || 1000)))}
                className="w-24 px-2 py-1 rounded bg-slate-950 border border-slate-700 font-mono text-white text-right"
              />
            </label>
          </div>
        </div>

        {actionError && (
          <div className="rounded-lg bg-rose-950/50 border border-rose-500/50 px-3 py-2 text-xs text-rose-200 font-mono">
            {actionError}
          </div>
        )}
      </section>

      {/* 2. Real-Time KPI Row */}
      <section id="phase4b-kpi-row" className="grid grid-cols-2 md:grid-cols-3 xl:grid-cols-6 gap-3">
        <div className="soc-card rounded-xl p-3.5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Events Scored</span>
            <Activity className="w-4 h-4 text-cyan-400" />
          </div>
          <div className="text-2xl font-extrabold font-mono tabular-nums text-white mt-1.5">
            {kpis.totalEvents.toLocaleString()}
          </div>
          <div className="text-[11px] font-mono text-slate-400 mt-1">
            {kpis.batchCount} micro-batches (5s trigger)
          </div>
        </div>

        <div className="soc-card rounded-xl p-3.5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Live Throughput</span>
            <Zap className="w-4 h-4 text-emerald-400" />
          </div>
          <div className="text-2xl font-extrabold font-mono tabular-nums text-emerald-300 mt-1.5">
            {kpis.liveTps.toFixed(1)} <span className="text-xs font-normal text-slate-400">tx/s</span>
          </div>
          <div className="text-[11px] font-mono text-slate-400 mt-1">
            5 concurrent store gateways
          </div>
        </div>

        <div className="soc-card rounded-xl p-3.5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>E2E Latency (Avg / p95)</span>
            <Gauge className="w-4 h-4 text-sky-400" />
          </div>
          <div className="text-xl font-extrabold font-mono tabular-nums text-white mt-1.5">
            {Math.round(kpis.avgLatency).toLocaleString()}
            <span className="text-slate-500 mx-1">/</span>
            <span className="text-amber-300">{Math.round(kpis.p95Latency).toLocaleString()}</span>
            <span className="text-xs font-normal text-slate-400 ml-1">ms</span>
          </div>
          <div className="text-[11px] font-mono text-slate-400 mt-1">
            Kafka ingest → MLlib → Alert sink
          </div>
        </div>

        <div className="soc-card rounded-xl p-3.5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>SOC Tier Counts</span>
            <ShieldAlert className="w-4 h-4 text-red-400" />
          </div>
          <div className="flex items-baseline gap-2 mt-1.5 font-mono tabular-nums">
            <span className="text-lg font-extrabold text-red-400" title="BLOCK (≥ 0.80)">
              {alertStats.BLOCK || 0}B
            </span>
            <span className="text-slate-600">/</span>
            <span className="text-lg font-extrabold text-amber-300" title="ALERT (≥ 0.70)">
              {alertStats.ALERT || 0}A
            </span>
            <span className="text-slate-600">/</span>
            <span className="text-lg font-extrabold text-cyan-300" title="REVIEW (≥ 0.55)">
              {alertStats.REVIEW || 0}R
            </span>
          </div>
          <div className="text-[11px] font-mono text-emerald-300 mt-1">
            {alertStats.true_frauds || 0} confirmed true frauds
          </div>
        </div>

        <div className="soc-card rounded-xl p-3.5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Fraud $ Flagged</span>
            <DollarSign className="w-4 h-4 text-amber-400" />
          </div>
          <div className="text-2xl font-extrabold font-mono tabular-nums text-amber-200 mt-1.5">
            ${Number(alertStats.flagged_usd || 0).toLocaleString('en-US', { maximumFractionDigits: 0 })}
          </div>
          <div className="text-[11px] font-mono text-emerald-300 mt-1">
            ${Number(alertStats.true_fraud_usd || 0).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })} confirmed fraud $
          </div>
        </div>

        <div className="soc-card rounded-xl p-3.5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Cold-Start Defense</span>
            <Store className="w-4 h-4 text-purple-400" />
          </div>
          <div className="text-2xl font-extrabold font-mono tabular-nums text-purple-300 mt-1.5">
            {(alertStats.cold_start_alerts || kpis.csBatchAlerts || 0).toLocaleString()}
          </div>
          <div className="text-[11px] font-mono text-slate-300 mt-1">
            {alertStats.cold_start_true_frauds || 0} unseen-store frauds caught
          </div>
        </div>
      </section>

      {/* 3. Live Recharts Telemetry Row */}
      <section className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        {/* Throughput Chart */}
        <div className="soc-panel rounded-xl p-4">
          <div className="flex items-center justify-between gap-2 mb-3">
            <div>
              <h2 className="text-sm font-bold text-white">Live Micro-Batch Processing Throughput (tx/sec)</h2>
              <p className="text-xs text-slate-400 projector-hide">
                Tailed in real time from outputs/phase4b_batch_metrics.csv
              </p>
            </div>
            {!liveSessionStarted && historicalBatches.length > 0 && (
              <button
                type="button"
                onClick={() => setShowBaselinePreview((v) => !v)}
                className="px-2.5 py-1 rounded-md text-[11px] font-mono bg-slate-800 hover:bg-slate-700 text-cyan-300 border border-slate-700"
              >
                {showBaselinePreview ? 'Hide Audit Preview' : 'Preview Last 14-Batch Run'}
              </button>
            )}
          </div>

          <div className="h-[220px] w-full">
            {activeBatches.length === 0 ? (
              <div className="h-full rounded-lg border border-dashed border-slate-800 flex flex-col items-center justify-center text-xs text-slate-400 gap-1.5">
                <span>Waiting for live Spark Structured Streaming micro-batches...</span>
                <span className="font-mono text-[11px] text-slate-500">
                  Click &ldquo;Start Phase 4B&rdquo; above to stream real-time telemetry
                </span>
              </div>
            ) : (
              <ResponsiveContainer width="100%" height="100%">
                <AreaChart data={activeBatches} margin={{ top: 8, right: 14, left: 0, bottom: 0 }}>
                  <defs>
                    <linearGradient id="tpsGrad" x1="0" y1="0" x2="0" y2="1">
                      <stop offset="5%" stopColor="#10b981" stopOpacity={0.45} />
                      <stop offset="95%" stopColor="#10b981" stopOpacity={0.02} />
                    </linearGradient>
                  </defs>
                  <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                  <XAxis
                    dataKey="batch_id"
                    stroke="#94a3b8"
                    fontSize={11}
                    tickFormatter={(v) => `B${v}`}
                  />
                  <YAxis stroke="#94a3b8" fontSize={11} />
                  <Tooltip
                    contentStyle={{
                      backgroundColor: '#090f1d',
                      borderColor: '#334155',
                      borderRadius: '0.5rem',
                      fontSize: '12px',
                    }}
                    formatter={(val, name) => [
                      name === 'throughput_tps' ? `${Number(val).toFixed(1)} tx/s` : val,
                      name === 'throughput_tps' ? 'Throughput' : name,
                    ]}
                    labelFormatter={(b) => `Micro-Batch #${b}`}
                  />
                  <Area
                    type="monotone"
                    dataKey="throughput_tps"
                    name="throughput_tps"
                    stroke="#10b981"
                    strokeWidth={2.5}
                    fill="url(#tpsGrad)"
                    isAnimationActive={false}
                  />
                </AreaChart>
              </ResponsiveContainer>
            )}
          </div>
        </div>

        {/* Latency Chart */}
        <div className="soc-panel rounded-xl p-4">
          <div className="flex items-center justify-between gap-2 mb-3">
            <div>
              <h2 className="text-sm font-bold text-white">End-to-End Micro-Batch Latency (Avg vs. p95 ms)</h2>
              <p className="text-xs text-slate-400 projector-hide">
                Ingestion timestamp → Broadcast join → GBT Tuned scoring → HDFS + Kafka sinks
              </p>
            </div>
            <span className="text-[11px] font-mono px-2 py-0.5 rounded bg-slate-800 text-slate-300 border border-slate-700">
              5,000 ms Trigger SLA
            </span>
          </div>

          <div className="h-[220px] w-full">
            {activeBatches.length === 0 ? (
              <div className="h-full rounded-lg border border-dashed border-slate-800 flex flex-col items-center justify-center text-xs text-slate-400 gap-1.5">
                <span>No active micro-batch latency samples yet.</span>
                <span className="font-mono text-[11px] text-slate-500">
                  Avg & p95 latency curves update automatically every 5 seconds
                </span>
              </div>
            ) : (
              <ResponsiveContainer width="100%" height="100%">
                <LineChart data={activeBatches} margin={{ top: 8, right: 14, left: 0, bottom: 0 }}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                  <XAxis
                    dataKey="batch_id"
                    stroke="#94a3b8"
                    fontSize={11}
                    tickFormatter={(v) => `B${v}`}
                  />
                  <YAxis stroke="#94a3b8" fontSize={11} />
                  <Tooltip
                    contentStyle={{
                      backgroundColor: '#090f1d',
                      borderColor: '#334155',
                      borderRadius: '0.5rem',
                      fontSize: '12px',
                    }}
                    formatter={(val, name) => [`${Number(val).toFixed(0)} ms`, name]}
                    labelFormatter={(b) => `Micro-Batch #${b}`}
                  />
                  <Legend wrapperStyle={{ fontSize: '11px' }} />
                  <Line
                    type="monotone"
                    dataKey="avg_latency_ms"
                    name="Avg Latency (ms)"
                    stroke="#38bdf8"
                    strokeWidth={2.5}
                    dot={{ r: 3 }}
                    isAnimationActive={false}
                  />
                  <Line
                    type="monotone"
                    dataKey="p95_latency_ms"
                    name="p95 Latency (ms)"
                    stroke="#f59e0b"
                    strokeWidth={2.5}
                    dot={{ r: 3 }}
                    isAnimationActive={false}
                  />
                </LineChart>
              </ResponsiveContainer>
            )}
          </div>
        </div>
      </section>

      {/* 4. Main Split: Live SOC Fraud Alert Feed (Left 7 cols) + Custom Attack Simulator (Right 5 cols) */}
      <section className="grid grid-cols-1 xl:grid-cols-12 gap-4">
        {/* Live SOC Fraud Alert Feed */}
        <div id="soc-alert-feed-panel" className="xl:col-span-7 soc-panel rounded-xl p-4 flex flex-col">
          <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
            <div>
              <h2 className="text-sm font-bold text-white flex items-center gap-2">
                Live SOC Fraud Alert Feed
                <span className="text-xs font-mono px-2 py-0.5 rounded bg-slate-800 text-cyan-300 border border-slate-700">
                  {filteredAlerts.length} / {liveAlerts.length}
                </span>
              </h2>
              <p className="text-xs text-slate-400 projector-hide">
                Click any alert row to open the Transaction Inspection Drawer & probability gauge
              </p>
            </div>

            {/* Tier Filter Pills */}
            <div className="flex flex-wrap items-center gap-1.5">
              {[
                { key: 'ALL', label: 'ALL', cls: 'text-slate-200 border-slate-700' },
                { key: 'BLOCK', label: 'BLOCK', cls: 'text-red-300 border-red-500/40' },
                { key: 'ALERT', label: 'ALERT', cls: 'text-amber-300 border-amber-500/40' },
                { key: 'REVIEW', label: 'REVIEW', cls: 'text-cyan-300 border-cyan-500/40' },
              ].map((t) => (
                <button
                  key={t.key}
                  id={`alert-filter-tier-${t.key.toLowerCase()}`}
                  type="button"
                  onClick={() => setTierFilter(t.key)}
                  className={`px-2.5 py-1 rounded-md text-xs font-mono font-bold border transition-all ${
                    tierFilter === t.key
                      ? 'bg-slate-800 ring-1 ring-cyan-400 ' + t.cls
                      : 'bg-slate-950/60 opacity-75 hover:opacity-100 ' + t.cls
                  }`}
                >
                  {t.label}
                </button>
              ))}
            </div>
          </div>

          {/* Toggles + Search Row */}
          <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
            <div className="flex flex-wrap items-center gap-2">
              <button
                id="toggle-cold-start-only"
                type="button"
                onClick={() => setColdStartOnly((v) => !v)}
                className={`px-2.5 py-1 rounded-lg text-xs font-mono font-semibold border transition-colors ${
                  coldStartOnly
                    ? 'bg-purple-500/25 text-purple-200 border-purple-400'
                    : 'bg-slate-900 text-slate-300 border-slate-700 hover:border-purple-500/50'
                }`}
              >
                COLD-START ONLY
              </button>
              <button
                id="toggle-true-fraud-only"
                type="button"
                onClick={() => setTrueFraudOnly((v) => !v)}
                className={`px-2.5 py-1 rounded-lg text-xs font-mono font-semibold border transition-colors ${
                  trueFraudOnly
                    ? 'bg-emerald-500/25 text-emerald-200 border-emerald-400'
                    : 'bg-slate-900 text-slate-300 border-slate-700 hover:border-emerald-500/50'
                }`}
              >
                TRUE FRAUD ONLY
              </button>
            </div>

            <div className="relative flex-1 min-w-[190px] max-w-xs">
              <Search className="w-3.5 h-3.5 text-slate-400 absolute left-2.5 top-1/2 -translate-y-1/2" />
              <input
                id="input-alert-search"
                type="text"
                value={searchQuery}
                onChange={(e) => setSearchQuery(e.target.value)}
                placeholder="Filter merchant, MCC, state, tx_id..."
                className="w-full pl-8 pr-3 py-1 rounded-lg bg-slate-950 border border-slate-700 text-xs text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-cyan-400"
              />
            </div>
          </div>

          {/* Alert Feed Table */}
          <div className="overflow-auto max-h-[410px] rounded-lg border border-slate-800 bg-slate-950/60 flex-1">
            <table className="w-full text-left border-collapse text-xs">
              <thead className="sticky top-0 bg-slate-900/95 text-slate-300 font-mono text-[11px] uppercase border-b border-slate-800 z-10">
                <tr>
                  <th className="py-2.5 px-2.5">Tier</th>
                  <th className="py-2.5 px-2">Prob</th>
                  <th className="py-2.5 px-2 text-right">Amount</th>
                  <th className="py-2.5 px-2.5">Merchant / Flags</th>
                  <th className="py-2.5 px-2">Channel / MCC</th>
                  <th className="py-2.5 px-2 text-right">Lat</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/60">
                {filteredAlerts.length === 0 ? (
                  <tr>
                    <td colSpan={6} className="py-12 text-center text-slate-400">
                      {liveAlerts.length === 0
                        ? 'No live Kafka alerts received yet on payguard.fraud.alerts.'
                        : 'No alerts match your current filter criteria.'}
                    </td>
                  </tr>
                ) : (
                  filteredAlerts.slice(0, 200).map((a, idx) => {
                    const dec = (a.decision || 'REVIEW').toUpperCase()
                    const isCs = Number(a.is_unseen_store) === 1
                    const isFraud = Number(a.is_fraud) === 1
                    const isSim = String(a.tx_id || '').startsWith('SIM-')
                    const tierBadge =
                      dec === 'BLOCK'
                        ? 'bg-red-500/20 text-red-300 border-red-500/40'
                        : dec === 'ALERT'
                          ? 'bg-amber-500/20 text-amber-300 border-amber-500/40'
                          : 'bg-cyan-500/20 text-cyan-300 border-cyan-500/40'

                    return (
                      <tr
                        key={`${a.tx_id}-${idx}`}
                        onClick={() => onSelectAlert(a)}
                        className={`cursor-pointer transition-colors hover:bg-slate-800/60 ${
                          isSim ? 'bg-sky-950/30' : ''
                        }`}
                      >
                        <td className="py-2 px-2.5 whitespace-nowrap">
                          <span className={`px-2 py-0.5 rounded font-mono font-bold text-[11px] border ${tierBadge}`}>
                            {dec}
                          </span>
                        </td>
                        <td className="py-2 px-2 font-mono font-bold tabular-nums text-white whitespace-nowrap">
                          {Number(a.prob_fraud || 0).toFixed(3)}
                        </td>
                        <td className="py-2 px-2 font-mono tabular-nums text-right text-slate-100 whitespace-nowrap">
                          ${Number(a.amount || 0).toFixed(2)}
                        </td>
                        <td className="py-2 px-2.5">
                          <div className="font-medium text-slate-100 truncate max-w-[200px]">
                            {a.store_name}{' '}
                            <span className="text-slate-400 font-mono text-[11px]">({a.merchant_state})</span>
                          </div>
                          <div className="flex flex-wrap items-center gap-1 mt-0.5">
                            {isSim && (
                              <span className="px-1.5 py-0.2 rounded text-[10px] font-mono font-bold bg-sky-500/20 text-sky-300 border border-sky-500/40">
                                {a.tx_id}
                              </span>
                            )}
                            {isFraud && (
                              <span className="px-1.5 py-0.2 rounded text-[10px] font-mono font-bold bg-emerald-500/20 text-emerald-300 border border-emerald-500/40">
                                TRUE FRAUD
                              </span>
                            )}
                            {isCs && (
                              <span className="px-1.5 py-0.2 rounded text-[10px] font-mono font-bold bg-purple-500/20 text-purple-300 border border-purple-500/40">
                                COLD-START STORE
                              </span>
                            )}
                          </div>
                        </td>
                        <td className="py-2 px-2 text-[11px] text-slate-300">
                          <div className="truncate max-w-[140px]">{a.use_chip}</div>
                          <div className="font-mono text-slate-400 truncate max-w-[140px]">
                            MCC {a.mcc}
                          </div>
                        </td>
                        <td className="py-2 px-2 font-mono tabular-nums text-right text-slate-300 whitespace-nowrap">
                          {a.latency_ms}ms
                        </td>
                      </tr>
                    )
                  })
                )}
              </tbody>
            </table>
          </div>
        </div>

        {/* Custom Transaction Attack Simulator */}
        <div id="custom-tx-simulator-panel" className="xl:col-span-5 soc-panel rounded-xl p-4 flex flex-col justify-between space-y-3">
          <div className="space-y-3">
            <div>
              <h2 className="text-sm font-bold text-white flex items-center gap-2">
                <Sparkles className="w-4 h-4 text-cyan-400" />
                Custom Transaction Attack Simulator
              </h2>
              <p className="text-xs text-slate-400">
                Injects a synthetic <code className="text-cyan-300">SIM-*</code> event directly into{' '}
                <code className="text-cyan-300">payguard.transactions.raw</code> & tracks live Spark MLlib scoring
              </p>
            </div>

            {/* 3 One-Click Presets */}
            <div className="space-y-1.5">
              <div className="text-[11px] font-semibold uppercase tracking-wider text-slate-400">
                One-Click Defense Presets
              </div>
              <div className="grid grid-cols-1 gap-1.5">
                {SIM_PRESETS.map((p) => (
                  <button
                    key={p.id}
                    id={p.id}
                    type="button"
                    onClick={() => handleApplyPreset(p)}
                    className={`text-left px-3 py-2 rounded-lg border text-xs transition-all flex items-center justify-between gap-2 ${p.tone}`}
                  >
                    <span className="font-semibold">{p.label}</span>
                    <span className="text-[10px] font-mono uppercase px-1.5 py-0.5 rounded bg-black/40 shrink-0">
                      {p.shortTag}
                    </span>
                  </button>
                ))}
              </div>
            </div>

            {/* Editable Payload Form */}
            <form onSubmit={handleInjectSubmit} className="space-y-2.5 pt-1">
              <div className="grid grid-cols-2 gap-2 text-xs">
                <label className="space-y-1">
                  <span className="text-slate-400">Amount (USD)</span>
                  <input
                    id="sim-amount"
                    type="number"
                    step="0.01"
                    value={simForm.amount}
                    onChange={(e) => setSimForm({ ...simForm, amount: Number(e.target.value) })}
                    className="w-full px-2.5 py-1.5 rounded bg-slate-950 border border-slate-700 font-mono text-white"
                  />
                </label>

                <label className="space-y-1">
                  <span className="text-slate-400">Payment Channel</span>
                  <select
                    id="sim-channel"
                    value={simForm.use_chip}
                    onChange={(e) => {
                      const ch = e.target.value
                      const online = ch === 'Online Transaction'
                      setSimForm({
                        ...simForm,
                        use_chip: ch,
                        merchant_city: online ? 'ONLINE' : simForm.merchant_city === 'ONLINE' ? 'Columbus' : simForm.merchant_city,
                        merchant_state: online ? 'ONLINE' : simForm.merchant_state === 'ONLINE' ? 'OH' : simForm.merchant_state,
                      })
                    }}
                    className="w-full px-2 py-1.5 rounded bg-slate-950 border border-slate-700 text-white"
                  >
                    <option value="Online Transaction">Online Transaction</option>
                    <option value="Chip Transaction">Chip Transaction</option>
                    <option value="Swipe Transaction">Swipe Transaction</option>
                  </select>
                </label>

                <label className="space-y-1">
                  <span className="text-slate-400">MCC Code</span>
                  <input
                    id="sim-mcc"
                    type="text"
                    value={simForm.mcc}
                    onChange={(e) => setSimForm({ ...simForm, mcc: e.target.value })}
                    className="w-full px-2.5 py-1.5 rounded bg-slate-950 border border-slate-700 font-mono text-white"
                  />
                </label>

                <label className="space-y-1">
                  <span className="text-slate-400">Merchant State / Country</span>
                  <input
                    id="sim-state"
                    type="text"
                    value={simForm.merchant_state}
                    onChange={(e) => setSimForm({ ...simForm, merchant_state: e.target.value })}
                    className="w-full px-2.5 py-1.5 rounded bg-slate-950 border border-slate-700 font-mono text-white"
                  />
                </label>

                <label className="space-y-1">
                  <span className="text-slate-400">Auth Error Signal</span>
                  <select
                    id="sim-errors"
                    value={simForm.errors}
                    onChange={(e) => setSimForm({ ...simForm, errors: e.target.value })}
                    className="w-full px-2 py-1.5 rounded bg-slate-950 border border-slate-700 text-white"
                  >
                    <option value="No Error">No Error</option>
                    <option value="Bad CVV">Bad CVV</option>
                    <option value="Bad PIN">Bad PIN</option>
                    <option value="Insufficient Balance">Insufficient Balance</option>
                    <option value="Technical Glitch">Technical Glitch</option>
                  </select>
                </label>

                <label className="space-y-1">
                  <span className="text-slate-400">Store Visibility</span>
                  <select
                    id="sim-cold-start"
                    value={simForm.is_unseen_store}
                    onChange={(e) => {
                      const unseen = Number(e.target.value)
                      setSimForm({
                        ...simForm,
                        is_unseen_store: unseen,
                        merchant_id: unseen === 1 ? '-7612125958779127065' : '5901051046357996347',
                      })
                    }}
                    className="w-full px-2 py-1.5 rounded bg-slate-950 border border-slate-700 text-white"
                  >
                    <option value={1}>Cold-Start Unseen Store (1)</option>
                    <option value={0}>Known Historical Store (0)</option>
                  </select>
                </label>

                <label className="space-y-1">
                  <span className="text-slate-400">User ID / Card ID</span>
                  <div className="grid grid-cols-2 gap-1">
                    <input
                      type="number"
                      value={simForm.user_id}
                      onChange={(e) => setSimForm({ ...simForm, user_id: Number(e.target.value) })}
                      className="w-full px-2 py-1.5 rounded bg-slate-950 border border-slate-700 font-mono text-white"
                    />
                    <input
                      type="number"
                      value={simForm.card_id}
                      onChange={(e) => setSimForm({ ...simForm, card_id: Number(e.target.value) })}
                      className="w-full px-2 py-1.5 rounded bg-slate-950 border border-slate-700 font-mono text-white"
                    />
                  </div>
                </label>

                <label className="space-y-1">
                  <span className="text-slate-400">Hour (0–23 UTC)</span>
                  <input
                    type="number"
                    min={0}
                    max={23}
                    value={simForm.hour}
                    onChange={(e) => setSimForm({ ...simForm, hour: Number(e.target.value) })}
                    className="w-full px-2.5 py-1.5 rounded bg-slate-950 border border-slate-700 font-mono text-white"
                  />
                </label>
              </div>

              <button
                id="btn-inject-sim-tx"
                type="submit"
                disabled={simBusy || !clusterReady}
                className="w-full py-2.5 rounded-lg bg-cyan-500 hover:bg-cyan-400 disabled:opacity-40 text-slate-950 font-bold text-xs md:text-sm flex items-center justify-center gap-2 shadow-lg transition-all"
              >
                {simBusy ? <Loader2 className="w-4 h-4 animate-spin" /> : <Send className="w-4 h-4" />}
                Inject Custom Transaction into Kafka
              </button>
            </form>
          </div>

          {/* Live SIM-... Tracking Banner */}
          <div id="sim-tracking-banner" className="pt-2 border-t border-slate-800">
            {!latestSim ? (
              <div className="rounded-lg bg-slate-950/70 border border-slate-800 px-3 py-2.5 text-xs text-slate-400 font-mono flex items-center justify-between">
                <span>SIM Tracker Idle</span>
                <span className="text-slate-500">Select preset & click Inject</span>
              </div>
            ) : latestSim.status === 'ALERTED' && latestSim.alert ? (
              <div
                onClick={() => onSelectAlert(latestSim.alert)}
                className={`rounded-xl p-3 border cursor-pointer transition-all animate-pulse-once ${
                  latestSim.alert.decision === 'BLOCK'
                    ? 'bg-red-950/50 border-red-500 text-red-100'
                    : latestSim.alert.decision === 'ALERT'
                      ? 'bg-amber-950/50 border-amber-500 text-amber-100'
                      : 'bg-cyan-950/50 border-cyan-500 text-cyan-100'
                }`}
              >
                <div className="flex items-center justify-between text-xs font-mono font-bold">
                  <span>
                    [{latestSim.alert.decision}] {latestSim.tx_id} CAUGHT BY SPARK!
                  </span>
                  <span>p = {Number(latestSim.alert.prob_fraud).toFixed(4)}</span>
                </div>
                <div className="text-[11px] mt-1 flex items-center justify-between opacity-90">
                  <span>
                    ${Number(latestSim.alert.amount).toFixed(2)} · {latestSim.alert.store_name} ({latestSim.alert.merchant_state})
                  </span>
                  <span className="font-mono">{latestSim.alert.latency_ms} ms · Click to inspect</span>
                </div>
              </div>
            ) : latestSim.status === 'APPROVED_CLEAN' ? (
              <div className="rounded-xl p-3 border bg-emerald-950/40 border-emerald-500/60 text-emerald-100">
                <div className="flex items-center justify-between text-xs font-mono font-bold">
                  <span className="flex items-center gap-1.5">
                    <CheckCircle2 className="w-4 h-4 text-emerald-400" />
                    [APPROVE] {latestSim.tx_id} PASSED CLEANLY
                  </span>
                  <span>p &lt; 0.55</span>
                </div>
                <div className="text-[11px] mt-1 text-emerald-200/85">
                  Scored below 0.55 REVIEW cutoff in Spark micro-batch — written to HDFS Gold with zero SOC false alarm.
                </div>
              </div>
            ) : (
              <div className="rounded-xl p-3 border bg-sky-950/40 border-sky-500/50 text-sky-100">
                <div className="flex items-center justify-between text-xs font-mono font-bold">
                  <span className="flex items-center gap-1.5">
                    <Loader2 className="w-3.5 h-3.5 animate-spin text-sky-400" />
                    TRACKING {latestSim.tx_id} IN KAFKA → SPARK...
                  </span>
                  <span>${Number(latestSim.payload?.amount || 0).toFixed(2)}</span>
                </div>
                <div className="text-[11px] mt-1 text-sky-200/80">
                  {sparkIsLive
                    ? 'Awaiting next 5-second Spark Structured Streaming micro-batch...'
                    : 'Queued in Kafka topic payguard.transactions.raw (Start Phase 4B to score live).'}
                </div>
              </div>
            )}
          </div>
        </div>
      </section>

      {/* 5. Embedded 3-Terminal Console Panel */}
      <TerminalPanel terminals={terminals} logs={logs} onClearTerminal={onClearTerminal} />
    </div>
  )
}
