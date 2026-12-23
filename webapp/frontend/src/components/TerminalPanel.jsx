import React, { useEffect, useRef, useState } from 'react'
import { Terminal, Pause, Play, Trash2, Columns3, AppWindow, ArrowDownToLine } from 'lucide-react'

// Minimal ANSI escape sequence parser so alert_consumer.py colors render authentically
const ANSI_COLOR_MAP = {
  '91': 'text-red-400',
  '92': 'text-emerald-400',
  '93': 'text-amber-300',
  '96': 'text-cyan-300',
  '1': 'font-bold',
}

function renderAnsiLine(text) {
  if (!text || !text.includes('\x1b[')) {
    // Also highlight key Spark / Producer milestones cleanly
    if (text?.includes('[LIVE] PayGuard Structured Streaming is ACTIVE')) {
      return <span className="text-emerald-300 font-bold">{text}</span>
    }
    if (text?.startsWith('[batch')) {
      return <span className="text-cyan-200">{text}</span>
    }
    if (text?.includes('ERROR') || text?.includes('Traceback')) {
      return <span className="text-rose-400">{text}</span>
    }
    if (text?.includes('=== Replay Complete') || text?.includes('[SIM-INJECT]')) {
      return <span className="text-amber-300 font-semibold">{text}</span>
    }
    return <span>{text}</span>
  }

  const parts = text.split(/(\x1b\[[0-9;]*m)/g)
  let currentClasses = []
  const nodes = []

  parts.forEach((part, i) => {
    const match = part.match(/^\x1b\[([0-9;]*)m$/)
    if (match) {
      const codes = match[1].split(';')
      if (codes.includes('0') || match[1] === '') {
        currentClasses = []
      } else {
        codes.forEach((c) => {
          if (ANSI_COLOR_MAP[c] && !currentClasses.includes(ANSI_COLOR_MAP[c])) {
            currentClasses.push(ANSI_COLOR_MAP[c])
          }
        })
      }
    } else if (part) {
      nodes.push(
        <span key={i} className={currentClasses.join(' ')}>
          {part}
        </span>
      )
    }
  })

  return nodes
}

export function StatusPill({ label, state }) {
  const s = (state || 'STOPPED').toUpperCase()
  const styles = {
    STOPPED: 'bg-slate-800/90 text-slate-300 border-slate-700',
    STARTING: 'bg-amber-500/15 text-amber-300 border-amber-500/40',
    LIVE: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40',
    COMPLETED: 'bg-cyan-500/15 text-cyan-300 border-cyan-500/40',
    ERROR: 'bg-rose-500/20 text-rose-300 border-rose-500/50',
  }
  const dotStyles = {
    STOPPED: 'bg-slate-500',
    STARTING: 'bg-amber-400 animate-pulse',
    LIVE: 'bg-emerald-400 animate-pulse',
    COMPLETED: 'bg-cyan-400',
    ERROR: 'bg-rose-500',
  }

  return (
    <div className={`px-2.5 py-1 rounded-lg border text-xs font-mono flex items-center gap-2 ${styles[s] || styles.STOPPED}`}>
      <span className={`w-2 h-2 rounded-full ${dotStyles[s] || dotStyles.STOPPED}`} />
      {label && <span className="text-slate-300 font-sans font-medium">{label}:</span>}
      <span className="font-bold">{s}</span>
    </div>
  )
}

function SingleConsole({ id, title, subtitle, state, logs, autoScroll, paused, onClear }) {
  const containerRef = useRef(null)
  const [frozenLogs, setFrozenLogs] = useState(logs)

  useEffect(() => {
    if (!paused) {
      setFrozenLogs(logs)
    }
  }, [logs, paused])

  useEffect(() => {
    if (autoScroll && !paused && containerRef.current) {
      containerRef.current.scrollTop = containerRef.current.scrollHeight
    }
  }, [frozenLogs, autoScroll, paused])

  return (
    <div id={id} className="bg-[#04070f] border border-slate-800 rounded-xl flex flex-col overflow-hidden h-[300px]">
      <div className="px-3.5 py-2 bg-slate-900/90 border-b border-slate-800 flex items-center justify-between gap-2">
        <div className="min-w-0">
          <div className="text-xs font-semibold text-slate-100 truncate">{title}</div>
          <div className="text-[11px] font-mono text-slate-400 truncate projector-hide">{subtitle}</div>
        </div>
        <div className="flex items-center gap-2 shrink-0">
          <StatusPill state={state} />
          <button
            type="button"
            onClick={onClear}
            title="Clear terminal buffer"
            className="p-1 rounded bg-slate-800 hover:bg-slate-700 text-slate-300 border border-slate-700"
          >
            <Trash2 className="w-3.5 h-3.5" />
          </button>
        </div>
      </div>

      <div
        ref={containerRef}
        className="flex-1 overflow-y-auto p-3 font-mono text-[11.5px] leading-relaxed space-y-0.5 text-slate-300"
      >
        {frozenLogs.length === 0 ? (
          <div className="h-full flex items-center justify-center text-slate-500 text-xs italic">
            Awaiting process output...
          </div>
        ) : (
          frozenLogs.map((entry, idx) => (
            <div key={idx} className="whitespace-pre-wrap break-all hover:bg-slate-900/50 px-1 rounded">
              <span className="text-slate-500 select-none mr-2">[{entry.ts}]</span>
              {renderAnsiLine(entry.line)}
            </div>
          ))
        )}
      </div>
    </div>
  )
}

export default function TerminalPanel({ terminals, logs, onClearTerminal }) {
  const [viewMode, setViewMode] = useState('split') // 'split' | 'tabbed'
  const [activeTab, setActiveTab] = useState('spark')
  const [autoScroll, setAutoScroll] = useState(true)
  const [paused, setPaused] = useState(false)

  const specs = [
    {
      key: 'spark',
      title: 'Terminal 1 · Spark Structured Streaming Detector',
      subtitle: 'payguard-jupyter → spark://spark-master:7077 (stream_fraud_detector.py)',
    },
    {
      key: 'consumer',
      title: 'Terminal 2 · Kafka SOC Alert Consumer',
      subtitle: 'localhost:29092 → topic: payguard.fraud.alerts (alert_consumer.py)',
    },
    {
      key: 'producer',
      title: 'Terminal 3 · Multi-Gateway Transaction Producer',
      subtitle: 'localhost:29092 → topic: payguard.transactions.raw (5 gateways)',
    },
  ]

  return (
    <section id="phase4b-terminal-panel" className="soc-panel rounded-xl p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex items-center gap-2.5">
          <div className="p-2 rounded-lg bg-cyan-500/10 border border-cyan-500/30 text-cyan-300">
            <Terminal className="w-4 h-4" />
          </div>
          <div>
            <h2 className="text-sm font-bold text-white">Embedded 3-Terminal Phase 4B Orchestration Console</h2>
            <p className="text-xs text-slate-400 projector-hide">
              Live stdout/stderr piped over WebSocket (/ws/live) in strict startup order (T2 + T1 → wait for [LIVE] → T3)
            </p>
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <div className="inline-flex rounded-lg bg-slate-900 border border-slate-700 p-0.5">
            <button
              id="terminal-view-split"
              type="button"
              onClick={() => setViewMode('split')}
              className={`px-2.5 py-1 rounded-md text-xs font-medium flex items-center gap-1.5 ${
                viewMode === 'split' ? 'bg-cyan-500/20 text-cyan-200' : 'text-slate-400 hover:text-white'
              }`}
            >
              <Columns3 className="w-3.5 h-3.5" /> 3-Split
            </button>
            <button
              id="terminal-view-tabbed"
              type="button"
              onClick={() => setViewMode('tabbed')}
              className={`px-2.5 py-1 rounded-md text-xs font-medium flex items-center gap-1.5 ${
                viewMode === 'tabbed' ? 'bg-cyan-500/20 text-cyan-200' : 'text-slate-400 hover:text-white'
              }`}
            >
              <AppWindow className="w-3.5 h-3.5" /> Tabbed
            </button>
          </div>

          <button
            id="terminal-autoscroll-btn"
            type="button"
            onClick={() => setAutoScroll((v) => !v)}
            className={`px-2.5 py-1.5 rounded-lg text-xs font-medium border flex items-center gap-1.5 ${
              autoScroll
                ? 'bg-cyan-500/15 text-cyan-200 border-cyan-500/40'
                : 'bg-slate-800 text-slate-300 border-slate-700'
            }`}
          >
            <ArrowDownToLine className="w-3.5 h-3.5" />
            Auto-Scroll: {autoScroll ? 'ON' : 'OFF'}
          </button>

          <button
            id="terminal-pause-btn"
            type="button"
            onClick={() => setPaused((p) => !p)}
            className={`px-2.5 py-1.5 rounded-lg text-xs font-medium border flex items-center gap-1.5 ${
              paused
                ? 'bg-amber-500/20 text-amber-200 border-amber-500/40'
                : 'bg-slate-800 text-slate-300 border-slate-700'
            }`}
          >
            {paused ? <Play className="w-3.5 h-3.5" /> : <Pause className="w-3.5 h-3.5" />}
            {paused ? 'Resume Logs' : 'Pause'}
          </button>

          <button
            id="terminal-clear-all-btn"
            type="button"
            onClick={() => onClearTerminal('all')}
            className="px-2.5 py-1.5 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 flex items-center gap-1.5"
          >
            <Trash2 className="w-3.5 h-3.5" />
            Clear All
          </button>
        </div>
      </div>

      {viewMode === 'tabbed' && (
        <div className="flex flex-wrap gap-2 border-b border-slate-800 pb-2">
          {specs.map((sp) => (
            <button
              key={sp.key}
              id={`terminal-tab-${sp.key}`}
              type="button"
              onClick={() => setActiveTab(sp.key)}
              className={`px-3 py-1.5 rounded-lg text-xs font-medium border flex items-center gap-2 ${
                activeTab === sp.key
                  ? 'bg-cyan-500/15 text-cyan-200 border-cyan-500/40'
                  : 'bg-slate-900/70 text-slate-400 border-slate-800 hover:text-slate-200'
              }`}
            >
              <span>{sp.title}</span>
              <span className="font-mono text-[10px] px-1.5 py-0.5 rounded bg-slate-800 text-slate-300">
                {(logs[sp.key] || []).length}
              </span>
            </button>
          ))}
        </div>
      )}

      {viewMode === 'split' ? (
        <div className="grid grid-cols-1 lg:grid-cols-3 gap-3">
          {specs.map((sp) => (
            <SingleConsole
              key={sp.key}
              id={`console-${sp.key}`}
              title={sp.title}
              subtitle={sp.subtitle}
              state={terminals[sp.key]}
              logs={logs[sp.key] || []}
              autoScroll={autoScroll}
              paused={paused}
              onClear={() => onClearTerminal(sp.key)}
            />
          ))}
        </div>
      ) : (
        specs
          .filter((sp) => sp.key === activeTab)
          .map((sp) => (
            <SingleConsole
              key={sp.key}
              id={`console-${sp.key}`}
              title={sp.title}
              subtitle={sp.subtitle}
              state={terminals[sp.key]}
              logs={logs[sp.key] || []}
              autoScroll={autoScroll}
              paused={paused}
              onClear={() => onClearTerminal(sp.key)}
            />
          ))
      )}
    </section>
  )
}
