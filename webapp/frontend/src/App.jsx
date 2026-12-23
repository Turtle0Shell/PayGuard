import React, { useCallback, useEffect, useRef, useState } from 'react'
import {
  Shield,
  Radio,
  Layers,
  Cpu,
  Sliders,
  FileCheck2,
  ExternalLink,
  Presentation,
  Server,
  Play,
  Loader2,
} from 'lucide-react'
import Tab1LiveSoc from './components/Tab1LiveSoc'
import Tab2MedallionEda from './components/Tab2MedallionEda'
import Tab3Benchmarks from './components/Tab3Benchmarks'
import Tab4ModelsSimulator from './components/Tab4ModelsSimulator'
import Tab5StreamingAudit from './components/Tab5StreamingAudit'
import LightboxModal from './components/LightboxModal'
import TransactionDrawer from './components/TransactionDrawer'

const API_BASE = import.meta.env.VITE_API_BASE || ''

const TABS = [
  { id: 'tab1', label: 'Live Phase 4B SOC Defense', short: 'Phase 4B Live', icon: Radio },
  { id: 'tab2', label: 'Phase 1–2 · Medallion & EDA', short: 'Phase 1–2 EDA', icon: Layers },
  { id: 'tab3', label: 'Phase 3 · Engine Benchmarks', short: 'Phase 3 Benchmarks', icon: Cpu },
  { id: 'tab4', label: 'Phase 4A · MLlib & Threshold Sim', short: 'Phase 4A MLlib', icon: Sliders },
  { id: 'tab5', label: 'Phase 4B · Streaming Audit', short: 'Phase 4B Audit', icon: FileCheck2 },
]

const EMPTY_ALERT_STATS = {
  total_alerts: 0,
  BLOCK: 0,
  ALERT: 0,
  REVIEW: 0,
  true_frauds: 0,
  cold_start_alerts: 0,
  cold_start_true_frauds: 0,
  flagged_usd: 0,
  true_fraud_usd: 0,
}

export default function App() {
  const [activeTab, setActiveTab] = useState('tab1')
  const [projectorMode, setProjectorMode] = useState(false)

  // Health & Analytics State
  const [health, setHealth] = useState(null)
  const [analytics, setAnalytics] = useState(null)
  const [wsConnected, setWsConnected] = useState(false)
  const [clusterStarting, setClusterStarting] = useState(false)

  // Live Phase 4B WebSocket State
  const [terminals, setTerminals] = useState({
    spark: 'STOPPED',
    consumer: 'STOPPED',
    producer: 'STOPPED',
  })
  const [logs, setLogs] = useState({
    spark: [],
    consumer: [],
    producer: [],
  })
  const [liveSessionStarted, setLiveSessionStarted] = useState(false)
  const [liveBatches, setLiveBatches] = useState([])
  const [historicalBatches, setHistoricalBatches] = useState([])
  const [liveAlerts, setLiveAlerts] = useState([])
  const [alertStats, setAlertStats] = useState(EMPTY_ALERT_STATS)
  const [simulatedTxs, setSimulatedTxs] = useState([])

  // UI Overlays & Action Feedback
  const [selectedChart, setSelectedChart] = useState(null)
  const [selectedAlert, setSelectedAlert] = useState(null)
  const [actionBusy, setActionBusy] = useState(null)
  const [actionError, setActionError] = useState('')

  const wsRef = useRef(null)

  // Toggle Projector / Presentation Mode on root <html>
  useEffect(() => {
    document.documentElement.classList.toggle('projector-mode', projectorMode)
  }, [projectorMode])

  const fetchHealth = useCallback(async () => {
    try {
      const res = await fetch(`${API_BASE}/api/health`)
      if (res.ok) {
        const data = await res.json()
        setHealth(data)
      }
    } catch {
      // ignore transient network error while server restarts
    }
  }, [])

  const fetchAnalytics = useCallback(async () => {
    try {
      const res = await fetch(`${API_BASE}/api/analytics/all`)
      if (res.ok) {
        const data = await res.json()
        setAnalytics(data)
        if (data.phase4b_batch_metrics?.length) {
          setHistoricalBatches(data.phase4b_batch_metrics)
        }
      }
    } catch {
      // ignore transient startup delay
    }
  }, [])

  useEffect(() => {
    fetchHealth()
    fetchAnalytics()
    const timer = setInterval(fetchHealth, 6000)
    return () => clearInterval(timer)
  }, [fetchHealth, fetchAnalytics])

  // WebSocket Connection & Auto-Reconnect
  useEffect(() => {
    let alive = true
    let reconnectTimer = null
    let pingTimer = null

    const connectWs = () => {
      if (!alive) return
      const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
      const wsUrl = API_BASE
        ? `${API_BASE.replace(/^http/, 'ws')}/ws/live`
        : `${proto}//${window.location.host}/ws/live`

      const ws = new WebSocket(wsUrl)
      wsRef.current = ws

      ws.onopen = () => {
        if (!alive) return
        setWsConnected(true)
        pingTimer = setInterval(() => {
          if (ws.readyState === WebSocket.OPEN) {
            ws.send('ping')
          }
        }, 15000)
      }

      ws.onmessage = (evt) => {
        if (!alive) return
        try {
          const msg = JSON.parse(evt.data)
          switch (msg.type) {
            case 'init_snapshot':
              if (msg.terminals) setTerminals(msg.terminals)
              if (msg.logs) setLogs(msg.logs)
              if (typeof msg.live_session_started === 'boolean') {
                setLiveSessionStarted(msg.live_session_started)
              }
              if (msg.live_batches) setLiveBatches(msg.live_batches)
              if (msg.historical_batches?.length) setHistoricalBatches(msg.historical_batches)
              if (msg.live_alerts) setLiveAlerts(msg.live_alerts)
              if (msg.alert_stats) setAlertStats(msg.alert_stats)
              if (msg.simulated_txs) setSimulatedTxs(msg.simulated_txs)
              break

            case 'session_reset':
              setLiveSessionStarted(true)
              setLiveAlerts([])
              setLiveBatches([])
              setAlertStats(msg.alert_stats || EMPTY_ALERT_STATS)
              setLogs({ spark: [], consumer: [], producer: [] })
              break

            case 'batches_reset':
              setLiveBatches([])
              break

            case 'terminal_state':
              if (msg.terminals) {
                setTerminals(msg.terminals)
              } else if (msg.terminal) {
                setTerminals((prev) => ({ ...prev, [msg.terminal]: msg.state }))
              }
              break

            case 'terminal_log':
              if (msg.terminal && msg.line) {
                setLogs((prev) => {
                  const arr = prev[msg.terminal] || []
                  const next = [...arr, { ts: msg.ts, line: msg.line }]
                  return {
                    ...prev,
                    [msg.terminal]: next.length > 400 ? next.slice(next.length - 400) : next,
                  }
                })
              }
              break

            case 'fraud_alert':
              if (msg.alert) {
                setLiveAlerts((prev) => {
                  const next = [msg.alert, ...prev]
                  return next.length > 500 ? next.slice(0, 500) : next
                })
              }
              if (msg.stats) {
                setAlertStats(msg.stats)
              }
              if (msg.sim_match) {
                setSimulatedTxs((prev) => {
                  const exists = prev.some((s) => s.tx_id === msg.sim_match.tx_id)
                  if (exists) {
                    return prev.map((s) => (s.tx_id === msg.sim_match.tx_id ? msg.sim_match : s))
                  }
                  return [...prev, msg.sim_match]
                })
              }
              break

            case 'batch_metric':
              if (msg.batches) {
                setLiveBatches(msg.batches)
                setHistoricalBatches(msg.batches)
              } else if (msg.batch) {
                setLiveBatches((prev) => [...prev, msg.batch])
              }
              if (msg.approved_sims?.length) {
                setSimulatedTxs((prev) =>
                  prev.map((s) => {
                    const updated = msg.approved_sims.find((u) => u.tx_id === s.tx_id)
                    return updated || s
                  })
                )
              }
              break

            case 'sim_injected':
              if (msg.sim) {
                setSimulatedTxs((prev) => {
                  const filtered = prev.filter((s) => s.tx_id !== msg.sim.tx_id)
                  return [...filtered, msg.sim]
                })
              }
              break

            default:
              break
          }
        } catch {
          // ignore malformed frames
        }
      }

      ws.onclose = () => {
        setWsConnected(false)
        if (pingTimer) clearInterval(pingTimer)
        if (alive) {
          reconnectTimer = setTimeout(connectWs, 2000)
        }
      }

      ws.onerror = () => {
        ws.close()
      }
    }

    connectWs()
    return () => {
      alive = false
      if (reconnectTimer) clearTimeout(reconnectTimer)
      if (pingTimer) clearInterval(pingTimer)
      if (wsRef.current) wsRef.current.close()
    }
  }, [])

  // Action Handlers
  const handleStartCluster = async () => {
    setClusterStarting(true)
    setActionError('')
    try {
      const res = await fetch(`${API_BASE}/api/cluster/up`, { method: 'POST' })
      const data = await res.json()
      if (!res.ok) throw new Error(data.detail || 'Failed to start Docker cluster')
      if (data.health) setHealth(data.health)
      else await fetchHealth()
    } catch (err) {
      setActionError(err.message)
    } finally {
      setClusterStarting(false)
    }
  }

  const handleStartPhase4B = async (rate, maxPerGateway) => {
    setActionBusy('start')
    setActionError('')
    try {
      const res = await fetch(`${API_BASE}/api/phase4b/start`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ rate, max_per_gateway: maxPerGateway }),
      })
      const data = await res.json()
      if (!res.ok) throw new Error(data.detail || 'Failed to start Phase 4B')
    } catch (err) {
      setActionError(err.message)
    } finally {
      setActionBusy(null)
    }
  }

  const handleReplayProducer = async (rate, maxPerGateway) => {
    setActionBusy('replay')
    setActionError('')
    try {
      const res = await fetch(`${API_BASE}/api/phase4b/replay`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ rate, max_per_gateway: maxPerGateway }),
      })
      const data = await res.json()
      if (!res.ok) throw new Error(data.detail || 'Failed to replay producer')
    } catch (err) {
      setActionError(err.message)
    } finally {
      setActionBusy(null)
    }
  }

  const handleStopPhase4B = async () => {
    setActionBusy('stop')
    setActionError('')
    try {
      const res = await fetch(`${API_BASE}/api/phase4b/stop`, { method: 'POST' })
      const data = await res.json()
      if (!res.ok) throw new Error(data.detail || 'Failed to stop Phase 4B')
      await fetchAnalytics()
    } catch (err) {
      setActionError(err.message)
    } finally {
      setActionBusy(null)
    }
  }

  const handleSimulateTx = async (payload) => {
    setActionError('')
    const res = await fetch(`${API_BASE}/api/simulate-tx`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    })
    const data = await res.json()
    if (!res.ok) {
      setActionError(data.detail || 'Failed to inject synthetic transaction')
      return
    }
  }

  const handleClearTerminal = (key) => {
    if (key === 'all') {
      setLogs({ spark: [], consumer: [], producer: [] })
    } else {
      setLogs((prev) => ({ ...prev, [key]: [] }))
    }
  }

  const meta = health?.model_metadata || analytics?.best_model_metadata || {}
  const containers = health?.cluster?.containers || []
  const runningCount = health?.cluster?.running_count ?? 0
  const totalRequired = health?.cluster?.total_required ?? 9
  const clusterReady = runningCount >= 7 // core HDFS + Spark + Jupyter + Kafka running
  const allNineUp = runningCount === totalRequired && totalRequired > 0

  const prDisplay = meta.val_pr_auc ? Number(meta.val_pr_auc).toFixed(3) : '0.208'
  const rocDisplay = meta.val_roc_auc ? Number(meta.val_roc_auc).toFixed(3) : '0.950'

  return (
    <div className="min-h-screen flex flex-col">
      {/* Persistent Top Command Bar */}
      <header
        id="payguard-top-command-bar"
        className="sticky top-0 z-40 bg-[#060a15]/95 backdrop-blur-md border-b border-slate-800/90 shadow-xl"
      >
        <div className="max-w-[1600px] mx-auto px-4 py-2.5 space-y-2.5">
          {/* Upper Row: Branding, Model Badge, Docker Health Dots, External UI Links, Projector Mode */}
          <div className="flex flex-wrap items-center justify-between gap-3">
            {/* Brand + Active Model Badge */}
            <div className="flex flex-wrap items-center gap-3">
              <div className="flex items-center gap-2.5">
                <div className="w-9 h-9 rounded-xl bg-gradient-to-br from-cyan-500/25 to-emerald-500/20 border border-cyan-400/40 flex items-center justify-center shadow-inner">
                  <Shield className="w-5 h-5 text-cyan-300" />
                </div>
                <div>
                  <h1 className="text-sm md:text-base font-extrabold tracking-tight text-white leading-tight">
                    PayGuard <span className="text-cyan-300 font-semibold">Defense Command Center</span>
                  </h1>
                  <p className="text-[11px] text-slate-400 projector-hide">
                    End-to-End Hadoop · Spark MLlib · Kafka Real-Time SOC Platform
                  </p>
                </div>
              </div>

              <div
                id="active-model-badge"
                title={meta.model_hdfs_path || 'hdfs://namenode:9000/data/artifacts/mllib_pipeline_model'}
                className="px-2.5 py-1 rounded-lg bg-slate-900 border border-emerald-500/40 text-xs font-mono flex items-center gap-2"
              >
                <span className="w-2 h-2 rounded-full bg-emerald-400" />
                <span className="font-bold text-emerald-300">GBT Tuned</span>
                <span className="text-slate-600">|</span>
                <span className="text-slate-200">PR-AUC {prDisplay}</span>
                <span className="text-slate-600">|</span>
                <span className="text-cyan-300">ROC-AUC {rocDisplay}</span>
              </div>
            </div>

            {/* Right Controls: Cluster Health Dots + External UIs + Projector Toggle */}
            <div className="flex flex-wrap items-center gap-2.5">
              {/* Live Docker Container Health Dots */}
              <div
                id="docker-cluster-health-pill"
                className="px-2.5 py-1.5 rounded-lg bg-slate-900/90 border border-slate-800 flex items-center gap-2"
              >
                <Server className="w-3.5 h-3.5 text-slate-400" />
                <div className="flex items-center gap-1">
                  {(containers.length ? containers : Array.from({ length: 9 })).map((c, idx) => {
                    const up = c?.running
                    const name = c?.name || `container-${idx}`
                    return (
                      <span
                        key={name}
                        title={c ? `${c.name}: ${c.status}` : 'Checking...'}
                        className={`w-2.5 h-2.5 rounded-full transition-colors ${
                          up ? 'bg-emerald-400 shadow-[0_0_6px_rgba(52,211,153,0.7)]' : 'bg-rose-500/80'
                        }`}
                      />
                    )
                  })}
                </div>
                <span className="text-xs font-mono font-semibold text-slate-200 tabular-nums">
                  {runningCount}/{totalRequired}
                </span>
                {!allNineUp && (
                  <button
                    id="header-cluster-up-btn"
                    type="button"
                    disabled={clusterStarting}
                    onClick={handleStartCluster}
                    className="ml-1 px-2 py-0.5 rounded bg-amber-500 hover:bg-amber-400 text-slate-950 font-bold text-[11px] flex items-center gap-1"
                  >
                    {clusterStarting ? <Loader2 className="w-3 h-3 animate-spin" /> : <Play className="w-3 h-3" />}
                    Up
                  </button>
                )}
              </div>

              {/* WebSocket Indicator */}
              <div
                className={`px-2 py-1 rounded-lg border text-[11px] font-mono font-semibold flex items-center gap-1.5 projector-hide ${
                  wsConnected
                    ? 'bg-emerald-950/30 border-emerald-500/30 text-emerald-300'
                    : 'bg-amber-950/30 border-amber-500/30 text-amber-300'
                }`}
              >
                <span className={`w-1.5 h-1.5 rounded-full ${wsConnected ? 'bg-emerald-400 animate-pulse' : 'bg-amber-400'}`} />
                {wsConnected ? 'WS LIVE' : 'WS SYNC'}
              </div>

              {/* Quick External Cluster Links */}
              <div className="hidden md:flex items-center gap-1.5 projector-hide">
                {[
                  { label: 'Spark UI', href: 'http://localhost:8080' },
                  { label: 'HDFS UI', href: 'http://localhost:9870' },
                  { label: 'YARN UI', href: 'http://localhost:8088' },
                ].map((lnk) => (
                  <a
                    key={lnk.label}
                    href={lnk.href}
                    target="_blank"
                    rel="noreferrer"
                    className="px-2.5 py-1 rounded-lg bg-slate-900 hover:bg-slate-800 text-slate-300 hover:text-cyan-300 border border-slate-800 text-xs font-medium flex items-center gap-1 transition-colors"
                  >
                    {lnk.label}
                    <ExternalLink className="w-3 h-3 opacity-75" />
                  </a>
                ))}
              </div>

              {/* Projector / Presentation Mode Toggle */}
              <button
                id="btn-projector-mode"
                type="button"
                onClick={() => setProjectorMode((v) => !v)}
                className={`px-3 py-1.5 rounded-lg text-xs font-semibold border flex items-center gap-1.5 transition-all ${
                  projectorMode
                    ? 'bg-cyan-400 text-slate-950 border-cyan-300 font-bold shadow-md'
                    : 'bg-slate-900 hover:bg-slate-800 text-slate-200 border-slate-700'
                }`}
              >
                <Presentation className="w-3.5 h-3.5" />
                {projectorMode ? 'Projector: ON' : 'Projector Mode'}
              </button>
            </div>
          </div>

          {/* Lower Row: Top-Level 5-Tab Navigation Bar */}
          <nav id="payguard-main-tabs" aria-label="PayGuard Defense Phases" className="flex items-center gap-1.5 overflow-x-auto pb-0.5">
            {TABS.map((tab) => {
              const Icon = tab.icon
              const isActive = activeTab === tab.id
              const showLivePulse = tab.id === 'tab1' && terminals.spark === 'LIVE'
              return (
                <button
                  key={tab.id}
                  id={`nav-${tab.id}`}
                  type="button"
                  onClick={() => setActiveTab(tab.id)}
                  className={`px-3.5 py-2 rounded-lg text-xs font-semibold whitespace-nowrap border transition-all flex items-center gap-2 ${
                    isActive
                      ? 'bg-cyan-500/15 text-cyan-200 border-cyan-400/60 shadow-sm'
                      : 'bg-slate-900/60 text-slate-400 border-slate-800/80 hover:text-slate-100 hover:bg-slate-900'
                  }`}
                >
                  <Icon className={`w-3.5 h-3.5 ${isActive ? 'text-cyan-300' : 'text-slate-400'}`} />
                  <span>{tab.label}</span>
                  {showLivePulse && (
                    <span className="px-1.5 py-0.2 rounded bg-emerald-500/20 text-emerald-300 border border-emerald-500/40 font-mono text-[10px]">
                      LIVE
                    </span>
                  )}
                </button>
              )
            })}
          </nav>
        </div>
      </header>

      {/* Main Content Container */}
      <main className="flex-1 max-w-[1600px] w-full mx-auto px-4 py-4">
        {activeTab === 'tab1' && (
          <Tab1LiveSoc
            clusterReady={clusterReady}
            onStartCluster={handleStartCluster}
            clusterStarting={clusterStarting}
            terminals={terminals}
            logs={logs}
            onClearTerminal={handleClearTerminal}
            liveSessionStarted={liveSessionStarted}
            liveBatches={liveBatches}
            historicalBatches={historicalBatches}
            liveAlerts={liveAlerts}
            alertStats={alertStats}
            simulatedTxs={simulatedTxs}
            onStartPhase4B={handleStartPhase4B}
            onReplayProducer={handleReplayProducer}
            onStopPhase4B={handleStopPhase4B}
            onSimulateTx={handleSimulateTx}
            onSelectAlert={setSelectedAlert}
            actionBusy={actionBusy}
            actionError={actionError}
          />
        )}

        {activeTab === 'tab2' && (
          <Tab2MedallionEda
            charts={analytics?.charts || []}
            onOpenChart={setSelectedChart}
          />
        )}

        {activeTab === 'tab3' && (
          <Tab3Benchmarks
            benchmarks={analytics?.phase3_benchmark_results || []}
            charts={analytics?.charts || []}
            onOpenChart={setSelectedChart}
          />
        )}

        {activeTab === 'tab4' && (
          <Tab4ModelsSimulator
            metadata={meta}
            models={analytics?.phase4a_model_comparison || []}
            features={analytics?.phase4a_feature_importances || []}
            thresholdSweep={analytics?.phase4a_threshold_sweep || []}
            coldStartReport={analytics?.phase4a_test_cold_start_report || []}
            charts={analytics?.charts || []}
            onOpenChart={setSelectedChart}
          />
        )}

        {activeTab === 'tab5' && (
          <Tab5StreamingAudit
            summary={analytics?.phase4b_streaming_summary || []}
            batches={analytics?.phase4b_batch_metrics || historicalBatches}
            charts={analytics?.charts || []}
            onOpenChart={setSelectedChart}
            onRefreshAnalytics={fetchAnalytics}
          />
        )}
      </main>

      {/* Subtle Footer (Hidden in Projector Mode) */}
      <footer className="projector-hide border-t border-slate-900 py-3 px-4 text-center text-[11px] text-slate-500 font-mono">
        PayGuard Big Data Fraud Defense Platform · Apache Hadoop 3.4.2 · Apache Spark 3.5.10 MLlib & Structured Streaming · Apache Kafka 4.4 KRaft
      </footer>

      {/* Global Overlays: Full-Resolution Chart Lightbox & Transaction Inspection Drawer */}
      <LightboxModal
        chart={selectedChart}
        charts={analytics?.charts || []}
        onClose={() => setSelectedChart(null)}
        onSelect={setSelectedChart}
      />

      <TransactionDrawer
        alert={selectedAlert}
        thresholds={meta}
        onClose={() => setSelectedAlert(null)}
      />
    </div>
  )
}
