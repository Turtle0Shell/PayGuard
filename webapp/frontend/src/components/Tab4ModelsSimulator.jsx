import React, { useMemo, useState } from 'react'
import { Trophy, Sliders, ShieldCheck, BarChart3, Sparkles, DollarSign } from 'lucide-react'
import {
  ResponsiveContainer,
  LineChart,
  Line,
  BarChart,
  Bar,
  CartesianGrid,
  XAxis,
  YAxis,
  Tooltip,
  Legend,
  ReferenceLine,
} from 'recharts'
import { ChartGalleryCard } from './LightboxModal'

export default function Tab4ModelsSimulator({
  metadata = {},
  models = [],
  features = [],
  thresholdSweep = [],
  coldStartReport = [],
  charts = [],
  onOpenChart,
}) {
  const [selectedThr, setSelectedThr] = useState(0.7)

  const phaseCharts = charts.filter((c) => ['07', '08'].includes(c.id))

  // Match exact row from outputs/phase4a_threshold_sweep.csv
  const activeSweepRow = useMemo(() => {
    if (!thresholdSweep.length) return null
    const exact = thresholdSweep.find((r) => Math.abs(Number(r.threshold) - selectedThr) < 0.005)
    if (exact) return exact
    return thresholdSweep.reduce((prev, curr) =>
      Math.abs(curr.threshold - selectedThr) < Math.abs(prev.threshold - selectedThr) ? curr : prev
    )
  }, [thresholdSweep, selectedThr])

  const sweepChartData = useMemo(
    () =>
      thresholdSweep.map((r) => ({
        ...r,
        precision_pct: Number((r.precision * 100).toFixed(2)),
        recall_pct: Number((r.recall * 100).toFixed(2)),
        f1_pct: Number((r.f1 * 100).toFixed(2)),
      })),
    [thresholdSweep]
  )

  const tierInterpretation = useMemo(() => {
    if (selectedThr >= 0.8) {
      return {
        tier: 'BLOCK TIER (≥ 0.80)',
        cls: 'bg-red-500/20 text-red-300 border-red-500/50',
        note: 'High-precision auto-decline zone: minimizes false declines on cardholders while blocking highest-certainty attacks.',
      }
    }
    if (selectedThr >= 0.7) {
      return {
        tier: 'ALERT OPTIMAL F1 TIER (≥ 0.70)',
        cls: 'bg-amber-500/20 text-amber-300 border-amber-500/50',
        note: 'Global validation F1 maximum (F1 = 0.2880): triggers real-time SMS/App step-up verification challenge.',
      }
    }
    if (selectedThr >= 0.55) {
      return {
        tier: 'SOC REVIEW TIER (≥ 0.55)',
        cls: 'bg-cyan-500/20 text-cyan-300 border-cyan-500/50',
        note: 'Expanded recall watchband (55.63% val recall, 62.67% fraud $ caught): queued for asynchronous analyst review.',
      }
    }
    return {
      tier: 'AGGRESSIVE RECALL SWEEP (< 0.55)',
      cls: 'bg-slate-800 text-slate-200 border-slate-600',
      note: 'High recall sensitivity zone with elevated false-positive alert volume.',
    }
  }, [selectedThr])

  const overallSlice = coldStartReport.find((s) => s.slice.includes('Overall'))
  const knownSlice = coldStartReport.find((s) => s.slice.includes('Known'))
  const coldSlice = coldStartReport.find((s) => s.slice.includes('Cold-Start'))

  return (
    <div className="space-y-5">
      {/* 1. Model Comparison Table */}
      <section id="phase4a-model-comparison" className="soc-panel rounded-xl p-5 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="text-base font-bold text-white flex items-center gap-2">
              <Trophy className="w-4 h-4 text-amber-400" />
              Spark MLlib Candidate Model Comparison (<code className="text-cyan-300">phase4a_model_comparison.csv</code>)
            </h2>
            <p className="text-xs text-slate-400">
              Trained on channel-balanced 1:20 stratified <code className="text-slate-300">train_60</code> · Evaluated on full
              unresampled 4.97M-row out-of-time <code className="text-slate-300">val_20</code>
            </p>
          </div>
          <span className="px-2.5 py-1 rounded-lg bg-emerald-500/15 border border-emerald-500/40 text-xs font-mono font-bold text-emerald-300">
            Winner: {metadata.best_model_name || 'GBT Tuned (60 iters, d=5)'} · 11.2x PR-AUC vs LogReg
          </span>
        </div>

        <div className="overflow-x-auto rounded-lg border border-slate-800 bg-slate-950/70">
          <table className="w-full text-left border-collapse text-xs">
            <thead className="bg-slate-900/95 text-slate-300 font-mono text-[11px] uppercase border-b border-slate-800">
              <tr>
                <th className="py-2.5 px-3">Spark MLlib Pipeline Model</th>
                <th className="py-2.5 px-3 text-right">Val PR-AUC (Primary)</th>
                <th className="py-2.5 px-3 text-right">Val ROC-AUC</th>
                <th className="py-2.5 px-3 text-right">Card-Present PR-AUC</th>
                <th className="py-2.5 px-3 text-right">Train Time (s)</th>
                <th className="py-2.5 px-3 text-right">4.97M Val Eval (s)</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60">
              {models.map((m) => {
                const isWinner = m.is_best || m.model.includes('GBT Tuned')
                const prBarPct = Math.min(100, (Number(m.val_pr_auc || 0) / 0.22) * 100)
                return (
                  <tr
                    key={m.model}
                    className={`hover:bg-slate-800/50 ${isWinner ? 'bg-emerald-950/30' : ''}`}
                  >
                    <td className="py-3 px-3 font-semibold text-white">
                      <div className="flex items-center gap-2">
                        {isWinner && (
                          <span className="px-2 py-0.5 rounded text-[10px] font-mono font-bold bg-emerald-500/20 text-emerald-300 border border-emerald-500/40">
                            CHAMPION
                          </span>
                        )}
                        <span>{m.model}</span>
                      </div>
                    </td>
                    <td className="py-3 px-3 font-mono tabular-nums text-right">
                      <div className="flex items-center justify-end gap-2.5">
                        <div className="w-24 h-2 rounded-full bg-slate-800 overflow-hidden hidden sm:block">
                          <div
                            className={`h-full rounded-full ${isWinner ? 'bg-emerald-400' : 'bg-cyan-400'}`}
                            style={{ width: `${prBarPct}%` }}
                          />
                        </div>
                        <span className={`font-bold ${isWinner ? 'text-emerald-300 text-sm' : 'text-slate-100'}`}>
                          {Number(m.val_pr_auc).toFixed(5)}
                        </span>
                      </div>
                    </td>
                    <td className="py-3 px-3 font-mono font-semibold tabular-nums text-right text-cyan-200">
                      {Number(m.val_roc_auc).toFixed(4)}
                    </td>
                    <td className="py-3 px-3 font-mono tabular-nums text-right text-amber-200">
                      {Number(m.val_card_present_pr_auc).toFixed(5)}
                    </td>
                    <td className="py-3 px-3 font-mono tabular-nums text-right text-slate-300">
                      {Number(m.train_sec).toFixed(2)}s
                    </td>
                    <td className="py-3 px-3 font-mono tabular-nums text-right text-slate-300">
                      {Number(m.val_eval_sec).toFixed(2)}s
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      </section>

      {/* 2. Interactive Decision Threshold Simulator (0.10 to 0.95) */}
      <section id="phase4a-threshold-simulator" className="soc-panel rounded-xl p-5 space-y-4">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <h2 className="text-base font-bold text-white flex items-center gap-2">
              <Sliders className="w-4 h-4 text-cyan-400" />
              Interactive Decision Threshold Simulator (<code className="text-cyan-300">0.10 → 0.95</code>)
            </h2>
            <p className="text-xs text-slate-400">
              Backed directly by <code className="text-slate-300">outputs/phase4a_threshold_sweep.csv</code> (single-pass
              sweep across 4.97M validation transactions)
            </p>
          </div>

          {/* Quick-Jump Operating Cutoffs */}
          <div className="flex flex-wrap items-center gap-2">
            {[
              { thr: 0.55, label: '0.55 REVIEW', cls: 'border-cyan-500/50 text-cyan-300 bg-cyan-950/40' },
              { thr: 0.7, label: '0.70 ALERT (Optimal F1)', cls: 'border-amber-500/50 text-amber-300 bg-amber-950/40' },
              { thr: 0.8, label: '0.80 BLOCK', cls: 'border-red-500/50 text-red-300 bg-red-950/40' },
            ].map((preset) => (
              <button
                key={preset.thr}
                id={`thr-preset-${String(preset.thr).replace('.', '_')}`}
                type="button"
                onClick={() => setSelectedThr(preset.thr)}
                className={`px-3 py-1 rounded-lg text-xs font-mono font-bold border transition-all ${preset.cls} ${
                  Math.abs(selectedThr - preset.thr) < 0.005 ? 'ring-2 ring-white scale-[1.02]' : 'opacity-80 hover:opacity-100'
                }`}
              >
                {preset.label}
              </button>
            ))}
          </div>
        </div>

        {/* Slider Track + Active Tier Badge */}
        <div className="soc-card rounded-xl p-4 space-y-3">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-3">
              <span className="text-xs font-semibold uppercase tracking-wider text-slate-400">
                Active Cutoff τ =
              </span>
              <span id="threshold-current-value" className="text-2xl font-extrabold font-mono tabular-nums text-white">
                {selectedThr.toFixed(2)}
              </span>
              <span className={`px-2.5 py-0.5 rounded-md text-xs font-mono font-bold border ${tierInterpretation.cls}`}>
                {tierInterpretation.tier}
              </span>
            </div>
            <span className="text-xs text-slate-300">{tierInterpretation.note}</span>
          </div>

          <div className="pt-2 pb-1">
            <input
              id="threshold-sweep-slider"
              type="range"
              min={0.1}
              max={0.95}
              step={0.05}
              value={selectedThr}
              onChange={(e) => setSelectedThr(Number(Number(e.target.value).toFixed(2)))}
              className="w-full soc-slider"
            />
            <div className="flex justify-between text-[11px] font-mono text-slate-400 mt-2 px-0.5">
              <span>0.10</span>
              <span>0.25</span>
              <span>0.40</span>
              <span className="text-cyan-300 font-bold">0.55 REVIEW</span>
              <span className="text-amber-300 font-bold">0.70 ALERT</span>
              <span className="text-red-400 font-bold">0.80 BLOCK</span>
              <span>0.95</span>
            </div>
          </div>
        </div>

        {/* Dynamic Confusion & Business KPI Cards */}
        {activeSweepRow && (
          <div className="grid grid-cols-2 sm:grid-cols-4 xl:grid-cols-8 gap-2.5">
            <div className="soc-card rounded-xl p-3">
              <div className="text-[11px] text-slate-400 font-mono">True Positives (TP)</div>
              <div id="sim-metric-tp" className="text-lg font-extrabold font-mono tabular-nums text-emerald-300 mt-1">
                {activeSweepRow.TP.toLocaleString()}
              </div>
            </div>
            <div className="soc-card rounded-xl p-3">
              <div className="text-[11px] text-slate-400 font-mono">False Positives (FP)</div>
              <div id="sim-metric-fp" className="text-lg font-extrabold font-mono tabular-nums text-amber-300 mt-1">
                {activeSweepRow.FP.toLocaleString()}
              </div>
            </div>
            <div className="soc-card rounded-xl p-3">
              <div className="text-[11px] text-slate-400 font-mono">False Negatives (FN)</div>
              <div id="sim-metric-fn" className="text-lg font-extrabold font-mono tabular-nums text-rose-300 mt-1">
                {activeSweepRow.FN.toLocaleString()}
              </div>
            </div>
            <div className="soc-card rounded-xl p-3">
              <div className="text-[11px] text-slate-400 font-mono">Precision</div>
              <div id="sim-metric-precision" className="text-lg font-extrabold font-mono tabular-nums text-cyan-300 mt-1">
                {(activeSweepRow.precision * 100).toFixed(2)}%
              </div>
            </div>
            <div className="soc-card rounded-xl p-3">
              <div className="text-[11px] text-slate-400 font-mono">Recall</div>
              <div id="sim-metric-recall" className="text-lg font-extrabold font-mono tabular-nums text-sky-300 mt-1">
                {(activeSweepRow.recall * 100).toFixed(2)}%
              </div>
            </div>
            <div className="soc-card rounded-xl p-3">
              <div className="text-[11px] text-slate-400 font-mono">F1 Score</div>
              <div id="sim-metric-f1" className="text-lg font-extrabold font-mono tabular-nums text-white mt-1">
                {activeSweepRow.f1.toFixed(4)}
              </div>
            </div>
            <div className="soc-card rounded-xl p-3">
              <div className="text-[11px] text-slate-400 font-mono">FPR (%)</div>
              <div id="sim-metric-fpr" className="text-lg font-extrabold font-mono tabular-nums text-slate-200 mt-1">
                {activeSweepRow.fpr_pct.toFixed(4)}%
              </div>
            </div>
            <div className="soc-card rounded-xl p-3 border border-emerald-500/40 bg-emerald-950/20">
              <div className="text-[11px] text-emerald-300 font-mono">Fraud $ Caught</div>
              <div id="sim-metric-usd" className="text-lg font-extrabold font-mono tabular-nums text-emerald-300 mt-1">
                {activeSweepRow.fraud_usd_caught_pct.toFixed(2)}%
              </div>
            </div>
          </div>
        )}

        {/* Threshold Trade-Off Curve with Operating Cutoffs */}
        <div className="h-[250px] w-full pt-2">
          <ResponsiveContainer width="100%" height="100%">
            <LineChart data={sweepChartData} margin={{ top: 10, right: 20, left: 0, bottom: 5 }}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
              <XAxis dataKey="threshold" stroke="#94a3b8" fontSize={11} />
              <YAxis stroke="#94a3b8" fontSize={11} unit="%" domain={[0, 100]} />
              <Tooltip
                contentStyle={{
                  backgroundColor: '#090f1d',
                  borderColor: '#334155',
                  borderRadius: '0.5rem',
                  fontSize: '12px',
                }}
                labelFormatter={(t) => `Threshold τ = ${Number(t).toFixed(2)}`}
              />
              <Legend wrapperStyle={{ fontSize: '11px' }} />
              <ReferenceLine x={0.55} stroke="#22d3ee" strokeDasharray="4 4" label={{ value: 'REVIEW 0.55', fill: '#22d3ee', fontSize: 10 }} />
              <ReferenceLine x={0.7} stroke="#f59e0b" strokeDasharray="4 4" label={{ value: 'ALERT 0.70', fill: '#f59e0b', fontSize: 10 }} />
              <ReferenceLine x={0.8} stroke="#ef4444" strokeDasharray="4 4" label={{ value: 'BLOCK 0.80', fill: '#ef4444', fontSize: 10 }} />
              <ReferenceLine x={selectedThr} stroke="#ffffff" strokeWidth={2} />
              <Line type="monotone" dataKey="fraud_usd_caught_pct" name="Fraud $ Caught (%)" stroke="#10b981" strokeWidth={2.5} dot={false} />
              <Line type="monotone" dataKey="recall_pct" name="Recall (%)" stroke="#38bdf8" strokeWidth={2} dot={false} />
              <Line type="monotone" dataKey="precision_pct" name="Precision (%)" stroke="#f59e0b" strokeWidth={2} dot={false} />
              <Line type="monotone" dataKey="f1_pct" name="F1 Score (x100)" stroke="#e2e8f0" strokeWidth={2} dot={false} />
            </LineChart>
          </ResponsiveContainer>
        </div>
      </section>

      {/* 3. Cold-Start Proof Cards + Top 15 Feature Importances */}
      <section className="grid grid-cols-1 xl:grid-cols-12 gap-4">
        {/* Cold-Start vs Known Stores Evaluation */}
        <div id="phase4a-cold-start-proof" className="xl:col-span-6 soc-panel rounded-xl p-5 space-y-4">
          <div>
            <h2 className="text-base font-bold text-white flex items-center gap-2">
              <ShieldCheck className="w-4 h-4 text-emerald-400" />
              Held-Out Test Stream & Cold-Start Generalization Proof
            </h2>
            <p className="text-xs text-slate-400">
              4,793,778 unseen 2017–2020 transactions (<code className="text-slate-300">phase4a_test_cold_start_report.csv</code>)
            </p>
          </div>

          <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
            <div className="soc-card rounded-xl p-3.5 border-t-2 border-t-emerald-400">
              <div className="text-[11px] font-mono text-slate-400 uppercase">Total Fraud Prevented</div>
              <div className="text-xl font-extrabold font-mono tabular-nums text-emerald-300 mt-1">
                ${overallSlice ? overallSlice.fraud_usd_prevented.toLocaleString('en-US', { minimumFractionDigits: 2 }) : '182,398.92'}
              </div>
              <div className="text-[11px] text-slate-300 mt-1">
                ROC-AUC {overallSlice?.roc_auc?.toFixed(4) || '0.9753'} across 4.79M rows
              </div>
            </div>

            <div className="soc-card rounded-xl p-3.5 border-t-2 border-t-purple-400">
              <div className="text-[11px] font-mono text-purple-300 uppercase">8,930 Unseen Stores Recall</div>
              <div className="text-xl font-extrabold font-mono tabular-nums text-purple-200 mt-1">
                {coldSlice ? (coldSlice.recall * 100).toFixed(2) : '95.65'}%
              </div>
              <div className="text-[11px] text-slate-300 mt-1">
                66 / 69 cold-start frauds caught (ROC 0.9566)
              </div>
            </div>

            <div className="soc-card rounded-xl p-3.5 border-t-2 border-t-amber-400">
              <div className="text-[11px] font-mono text-amber-300 uppercase">Cold-Start Fraud $ Caught</div>
              <div className="text-xl font-extrabold font-mono tabular-nums text-amber-200 mt-1">
                {coldSlice ? coldSlice.fraud_usd_caught_pct.toFixed(2) : '89.39'}%
              </div>
              <div className="text-[11px] text-slate-300 mt-1">
                ${coldSlice?.fraud_usd_prevented?.toLocaleString() || '3,553.95'} saved on new stores
              </div>
            </div>
          </div>

          <div className="overflow-x-auto rounded-lg border border-slate-800 bg-slate-950/70">
            <table className="w-full text-left border-collapse text-xs">
              <thead className="bg-slate-900/95 text-slate-300 font-mono text-[11px] uppercase border-b border-slate-800">
                <tr>
                  <th className="py-2.5 px-3">Test Evaluation Slice</th>
                  <th className="py-2.5 px-2 text-right">Rows</th>
                  <th className="py-2.5 px-2 text-right">Frauds</th>
                  <th className="py-2.5 px-2 text-right">ROC-AUC</th>
                  <th className="py-2.5 px-2 text-right">Recall</th>
                  <th className="py-2.5 px-2 text-right">Fraud $ Caught</th>
                  <th className="py-2.5 px-3 text-right">$ Prevented</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/60">
                {coldStartReport.map((row) => {
                  const isCold = row.slice.includes('Cold-Start')
                  return (
                    <tr key={row.slice} className={isCold ? 'bg-purple-950/25' : 'hover:bg-slate-800/40'}>
                      <td className="py-2.5 px-3 font-semibold text-white">
                        {row.slice}
                      </td>
                      <td className="py-2.5 px-2 font-mono tabular-nums text-right text-slate-300">
                        {row.rows.toLocaleString()}
                      </td>
                      <td className="py-2.5 px-2 font-mono tabular-nums text-right text-slate-200">
                        {row.frauds.toLocaleString()}
                      </td>
                      <td className="py-2.5 px-2 font-mono tabular-nums text-right text-cyan-300">
                        {row.roc_auc.toFixed(4)}
                      </td>
                      <td className="py-2.5 px-2 font-mono font-bold tabular-nums text-right text-emerald-300">
                        {(row.recall * 100).toFixed(2)}%
                      </td>
                      <td className="py-2.5 px-2 font-mono tabular-nums text-right text-amber-200">
                        {row.fraud_usd_caught_pct.toFixed(2)}%
                      </td>
                      <td className="py-2.5 px-3 font-mono font-bold tabular-nums text-right text-white">
                        ${row.fraud_usd_prevented.toLocaleString('en-US', { minimumFractionDigits: 2 })}
                      </td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
          </div>
        </div>

        {/* Top 15 Feature Importances */}
        <div id="phase4a-feature-importances" className="xl:col-span-6 soc-panel rounded-xl p-5 space-y-3">
          <div className="flex items-center justify-between gap-2">
            <div>
              <h2 className="text-base font-bold text-white flex items-center gap-2">
                <BarChart3 className="w-4 h-4 text-cyan-400" />
                Top 15 GBT Tuned Feature Importances
              </h2>
              <p className="text-xs text-slate-400">
                Top 4 leak-free features account for <strong className="text-cyan-300">75.6%</strong> of total split gain
              </p>
            </div>
            <span className="text-[11px] font-mono text-slate-400 projector-hide">phase4a_feature_importances.csv</span>
          </div>

          <div className="h-[310px] w-full">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart
                data={features}
                layout="vertical"
                margin={{ top: 4, right: 24, left: 16, bottom: 4 }}
              >
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis type="number" stroke="#94a3b8" fontSize={11} unit="%" />
                <YAxis
                  type="category"
                  dataKey="feature"
                  width={155}
                  stroke="#e2e8f0"
                  fontSize={11}
                />
                <Tooltip
                  contentStyle={{
                    backgroundColor: '#090f1d',
                    borderColor: '#334155',
                    borderRadius: '0.5rem',
                    fontSize: '12px',
                  }}
                  formatter={(v) => [`${Number(v).toFixed(2)}%`, 'GBT Gain Share']}
                />
                <Bar dataKey="importance_pct" fill="#38bdf8" radius={[0, 5, 5, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>
      </section>

      {/* 4. Full-Resolution Charts 07–08 */}
      <section className="space-y-3">
        <div className="flex items-center justify-between">
          <h2 className="text-base font-bold text-white">Phase 4A PR Curves & Cold-Start Feature Diagnostics (Charts 07–08)</h2>
          <span className="text-xs font-mono text-slate-400">Click any chart for full-screen zoom</span>
        </div>
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
          {phaseCharts.map((chart) => (
            <ChartGalleryCard key={chart.id} chart={chart} onOpen={onOpenChart} />
          ))}
        </div>
      </section>
    </div>
  )
}
