import React from 'react'
import {
  X,
  ShieldAlert,
  AlertTriangle,
  Eye,
  Store,
  CreditCard,
  Clock,
  MapPin,
  AlertCircle,
  CheckCircle2,
  Sparkles,
} from 'lucide-react'

export default function TransactionDrawer({ alert, thresholds, onClose }) {
  if (!alert) return null

  const reviewThr = thresholds?.review_threshold ?? 0.55
  const alertThr = thresholds?.optimal_threshold ?? 0.7
  const blockThr = thresholds?.high_risk_block_threshold ?? 0.8

  const prob = Number(alert.prob_fraud || 0)
  const probPct = Math.min(100, Math.max(0, prob * 100))
  const decision = (alert.decision || 'REVIEW').toUpperCase()
  const isColdStart = Number(alert.is_unseen_store) === 1
  const isTrueFraud = Number(alert.is_fraud) === 1
  const isSim = String(alert.tx_id || '').startsWith('SIM-')

  const tierStyle =
    decision === 'BLOCK'
      ? {
          badge: 'bg-red-500/20 text-red-300 border-red-500/50',
          bar: 'bg-gradient-to-r from-amber-500 via-red-500 to-rose-500',
          icon: <ShieldAlert className="w-5 h-5 text-red-400" />,
          desc: `Auto-Declined Card Authorization (prob ≥ ${blockThr.toFixed(2)} BLOCK cutoff)`,
        }
      : decision === 'ALERT'
        ? {
            badge: 'bg-amber-500/20 text-amber-300 border-amber-500/50',
            bar: 'bg-gradient-to-r from-cyan-400 via-amber-400 to-amber-500',
            icon: <AlertTriangle className="w-5 h-5 text-amber-400" />,
            desc: `Step-Up SMS/App Challenge Triggered (prob ≥ ${alertThr.toFixed(2)} Optimal F1 ALERT cutoff)`,
          }
        : {
            badge: 'bg-cyan-500/20 text-cyan-300 border-cyan-500/50',
            bar: 'bg-gradient-to-r from-sky-500 to-cyan-400',
            icon: <Eye className="w-5 h-5 text-cyan-400" />,
            desc: `Queued for SOC Analyst Async Audit (prob ≥ ${reviewThr.toFixed(2)} REVIEW cutoff)`,
          }

  return (
    <div
      id="tx-inspection-drawer-backdrop"
      onClick={onClose}
      className="fixed inset-0 z-50 bg-black/70 backdrop-blur-xs flex justify-end"
    >
      <aside
        id="tx-inspection-drawer"
        onClick={(e) => e.stopPropagation()}
        className="w-full max-w-lg bg-[#090e1c] border-l border-slate-700/80 h-full overflow-y-auto p-6 shadow-2xl flex flex-col justify-between"
      >
        <div className="space-y-6">
          {/* Header */}
          <div className="flex items-start justify-between gap-3 pb-4 border-b border-slate-800">
            <div>
              <div className="flex flex-wrap items-center gap-2 mb-1.5">
                <span className={`px-2.5 py-0.5 rounded-md text-xs font-mono font-bold border ${tierStyle.badge}`}>
                  {decision}
                </span>
                {isTrueFraud ? (
                  <span className="px-2.5 py-0.5 rounded-md text-xs font-mono font-bold bg-emerald-500/20 text-emerald-300 border border-emerald-500/40">
                    TRUE FRAUD
                  </span>
                ) : (
                  <span className="px-2.5 py-0.5 rounded-md text-xs font-mono bg-slate-800 text-slate-300 border border-slate-700">
                    GROUND TRUTH: LEGIT (FP / AUDIT)
                  </span>
                )}
                {isColdStart && (
                  <span className="px-2.5 py-0.5 rounded-md text-xs font-mono font-bold bg-purple-500/20 text-purple-300 border border-purple-500/40">
                    COLD-START STORE
                  </span>
                )}
                {isSim && (
                  <span className="px-2 py-0.5 rounded-md text-xs font-mono font-bold bg-sky-500/20 text-sky-300 border border-sky-500/40 flex items-center gap-1">
                    <Sparkles className="w-3 h-3" /> INJECTED SIM
                  </span>
                )}
              </div>
              <h2 className="text-lg font-bold text-white font-mono">{alert.tx_id}</h2>
              <p className="text-xs text-slate-400 mt-0.5">{tierStyle.desc}</p>
            </div>
            <button
              id="tx-drawer-close-btn"
              type="button"
              onClick={onClose}
              className="p-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-300 border border-slate-700"
            >
              <X className="w-5 h-5" />
            </button>
          </div>

          {/* Probability Gauge against 0.55 / 0.70 / 0.80 */}
          <div className="soc-card rounded-xl p-4 space-y-3">
            <div className="flex items-baseline justify-between">
              <span className="text-xs font-semibold uppercase tracking-wider text-slate-400">
                MLlib GBT Fraud Probability
              </span>
              <span className="text-2xl font-extrabold font-mono tabular-nums text-white">
                {(prob * 100).toFixed(2)}%
                <span className="text-xs font-normal text-slate-400 ml-1.5">(p = {prob.toFixed(4)})</span>
              </span>
            </div>

            {/* Threshold Gauge Track */}
            <div className="relative pt-5 pb-3">
              <div className="h-3.5 w-full rounded-full bg-slate-900 border border-slate-700/80 overflow-hidden relative">
                <div
                  className={`h-full rounded-full transition-all duration-300 ${tierStyle.bar}`}
                  style={{ width: `${probPct}%` }}
                />
              </div>

              {/* Cutoff Markers: 0.55, 0.70, 0.80 */}
              {[
                { val: reviewThr, label: '0.55 REVIEW', color: 'text-cyan-400 border-cyan-400' },
                { val: alertThr, label: '0.70 ALERT', color: 'text-amber-400 border-amber-400' },
                { val: blockThr, label: '0.80 BLOCK', color: 'text-red-400 border-red-400' },
              ].map((m) => (
                <div
                  key={m.label}
                  className="absolute top-0 flex flex-col items-center -translate-x-1/2"
                  style={{ left: `${m.val * 100}%` }}
                >
                  <span className={`text-[10px] font-mono font-bold whitespace-nowrap ${m.color.split(' ')[0]}`}>
                    {m.val.toFixed(2)}
                  </span>
                  <div className={`h-5 border-l-2 border-dashed ${m.color.split(' ')[1]}`} />
                </div>
              ))}
            </div>

            <div className="grid grid-cols-3 gap-2 text-[11px] font-mono pt-1">
              <div className="px-2.5 py-1.5 rounded bg-cyan-950/40 border border-cyan-800/40 text-cyan-300">
                REVIEW ≥ {reviewThr.toFixed(2)}
              </div>
              <div className="px-2.5 py-1.5 rounded bg-amber-950/40 border border-amber-800/40 text-amber-300">
                ALERT ≥ {alertThr.toFixed(2)}
              </div>
              <div className="px-2.5 py-1.5 rounded bg-red-950/40 border border-red-800/40 text-red-300">
                BLOCK ≥ {blockThr.toFixed(2)}
              </div>
            </div>
          </div>

          {/* Primary Amount & Latency Cards */}
          <div className="grid grid-cols-2 gap-3">
            <div className="soc-card rounded-xl p-3.5">
              <div className="text-xs text-slate-400">Transaction Amount</div>
              <div className="text-xl font-bold font-mono tabular-nums text-white mt-1">
                ${Number(alert.amount || 0).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
              </div>
              <div className="text-[11px] text-slate-400 mt-0.5">{alert.use_chip}</div>
            </div>
            <div className="soc-card rounded-xl p-3.5">
              <div className="text-xs text-slate-400">End-to-End Stream Latency</div>
              <div className="text-xl font-bold font-mono tabular-nums text-cyan-300 mt-1">
                {Number(alert.latency_ms || 0).toLocaleString()} ms
              </div>
              <div className="text-[11px] text-slate-400 mt-0.5 font-mono">
                Micro-Batch #{alert.batch_id}
              </div>
            </div>
          </div>

          {/* Merchant & Cold-Start Details */}
          <div className="soc-card rounded-xl p-4 space-y-3">
            <div className="flex items-center gap-2 text-xs font-semibold uppercase tracking-wider text-slate-300">
              <Store className="w-4 h-4 text-cyan-400" />
              Merchant & Gateway Attribution
            </div>

            <div className="space-y-2 text-xs">
              <div className="flex justify-between gap-4 py-1 border-b border-slate-800/70">
                <span className="text-slate-400">Store Alias</span>
                <span className="font-semibold text-slate-100 text-right">{alert.store_name}</span>
              </div>
              <div className="flex justify-between gap-4 py-1 border-b border-slate-800/70">
                <span className="text-slate-400">Full Display Profile</span>
                <span className="text-slate-200 text-right max-w-[260px]">{alert.store_display_name}</span>
              </div>
              <div className="flex justify-between gap-4 py-1 border-b border-slate-800/70">
                <span className="text-slate-400">MCC Category</span>
                <span className="font-mono text-amber-300 text-right">
                  {alert.mcc} · {alert.mcc_description}
                </span>
              </div>
              <div className="flex justify-between gap-4 py-1 border-b border-slate-800/70">
                <span className="text-slate-400">Gateway Stream</span>
                <span className="font-mono text-slate-200">{alert.store_group}</span>
              </div>
              <div className="flex justify-between gap-4 py-1">
                <span className="text-slate-400">Cold-Start Status</span>
                <span className={isColdStart ? 'text-purple-300 font-semibold' : 'text-slate-300'}>
                  {isColdStart
                    ? 'Unseen in Train/Val (m_tx_cnt = 0 → Cold-Start Prior Fallback)'
                    : 'Known Store (Historical Train Baseline Available)'}
                </span>
              </div>
            </div>
          </div>

          {/* Cardholder, Channel, Geo & Error Signals */}
          <div className="soc-card rounded-xl p-4 space-y-3">
            <div className="flex items-center gap-2 text-xs font-semibold uppercase tracking-wider text-slate-300">
              <CreditCard className="w-4 h-4 text-cyan-400" />
              Cardholder, Channel & Risk Signals
            </div>

            <div className="grid grid-cols-2 gap-3 text-xs">
              <div className="p-2.5 rounded-lg bg-slate-900/80 border border-slate-800">
                <div className="text-slate-400 flex items-center gap-1">
                  <CreditCard className="w-3.5 h-3.5" /> User / Card Index
                </div>
                <div className="font-mono font-semibold text-slate-100 mt-1">
                  User #{alert.user_id} · Card #{alert.card_id}
                </div>
              </div>

              <div className="p-2.5 rounded-lg bg-slate-900/80 border border-slate-800">
                <div className="text-slate-400 flex items-center gap-1">
                  <MapPin className="w-3.5 h-3.5" /> Merchant State / Region
                </div>
                <div className="font-mono font-semibold text-slate-100 mt-1">
                  {alert.merchant_state}
                </div>
              </div>

              <div className="p-2.5 rounded-lg bg-slate-900/80 border border-slate-800">
                <div className="text-slate-400 flex items-center gap-1">
                  <AlertCircle className="w-3.5 h-3.5" /> Authorization Errors
                </div>
                <div
                  className={`font-mono font-semibold mt-1 ${
                    alert.errors && alert.errors !== 'No Error' ? 'text-rose-300' : 'text-emerald-300'
                  }`}
                >
                  {alert.errors || 'No Error'}
                </div>
              </div>

              <div className="p-2.5 rounded-lg bg-slate-900/80 border border-slate-800">
                <div className="text-slate-400 flex items-center gap-1">
                  <Clock className="w-3.5 h-3.5" /> Event Timestamp
                </div>
                <div className="font-mono font-semibold text-slate-100 mt-1">
                  {alert.event_timestamp}
                </div>
              </div>
            </div>
          </div>
        </div>

        <div className="pt-4 mt-6 border-t border-slate-800 flex items-center justify-between text-xs text-slate-400">
          <span className="flex items-center gap-1.5 font-mono">
            <CheckCircle2 className="w-4 h-4 text-emerald-400" />
            Persisted to HDFS Gold & Kafka Alerts
          </span>
          <button
            type="button"
            onClick={onClose}
            className="px-4 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-white font-medium border border-slate-700"
          >
            Close
          </button>
        </div>
      </aside>
    </div>
  )
}
