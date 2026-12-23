import React, { useState } from 'react'
import { Database, Layers, Award, ArrowRight, Calendar, TrendingUp, AlertOctagon, Store } from 'lucide-react'
import { ChartGalleryCard } from './LightboxModal'

const MEDALLION_STAGES = [
  {
    key: 'bronze',
    badge: 'BRONZE LAYER',
    title: 'Bronze 24.39M Raw CSV Ingestion',
    hdfsPath: 'hdfs://namenode:9000/data/bronze/*',
    color: 'border-amber-600/50 bg-amber-950/20 text-amber-200',
    accent: 'text-amber-400',
    metrics: ['24,386,900 raw transactions (2.4 GB)', '2,000 users · 6,146 cards · 109 ISO MCCs', 'Immutable HDFS raw landing zone'],
    details:
      'Preserves exact source fidelity from IBM TabFormer (credit_card_transactions-ibm_v2.csv, sd254_users.csv, sd254_cards.csv, mcc_codes.csv). Audited in a single distributed pass for nulls, $-prefixed currency strings, missing ZIP/state values on online vs. foreign transactions, and chronological span (1991–2020).',
  },
  {
    key: 'silver',
    badge: 'SILVER LAYER',
    title: 'Silver Parquet + Faker Merchants',
    hdfsPath: 'hdfs://namenode:9000/data/silver/*',
    color: 'border-cyan-500/50 bg-cyan-950/20 text-cyan-200',
    accent: 'text-cyan-400',
    metrics: ['Columnar Snappy Parquet partitioned by year', '100,343 deterministic Faker merchant profiles', 'PAN & CVV masked (card_last4 only) · 0 dropped rows'],
    details:
      'Standardizes timestamps, strips currency symbols, enforces PCI-style PAN/CVV masking on dim_cards, generates seeded deterministic business names for all 100,343 distinct merchant IDs (dim_merchants), and executes leak-free chronological 60/20/20 cuts into train_60, val_20, and 5-gateway test_20_stream.',
  },
  {
    key: 'gold',
    badge: 'GOLD LAYER',
    title: 'Gold BI Marts & Train-Only Priors',
    hdfsPath: 'hdfs://namenode:9000/data/gold/*',
    color: 'border-emerald-500/50 bg-emerald-950/20 text-emerald-200',
    accent: 'text-emerald-400',
    metrics: ['Bayesian-smoothed MCC priors (m = 100, train_60 only)', 'Leak-free user & merchant volume/ticket baselines', 'Real-time streaming Gold sinks & 15s windows'],
    details:
      'Computes executive BI marts alongside train_60-only statistical priors (priors_mcc, priors_user, priors_merchant). Deliberately avoids target-encoding merchant_id so brand-new cold-start stores (m_tx_cnt = 0) seamlessly fall back to MCC risk and user spending z-scores at inference time with zero train-serve skew.',
  },
]

export default function Tab2MedallionEda({ charts = [], onOpenChart }) {
  const [selectedStage, setSelectedStage] = useState('silver')
  const phaseCharts = charts.filter((c) => ['01', '02', '03', '04'].includes(c.id))
  const activeStage = MEDALLION_STAGES.find((s) => s.key === selectedStage) || MEDALLION_STAGES[1]

  return (
    <div className="space-y-5">
      {/* 1. Key Statistical Callout Badges */}
      <section id="phase2-eda-callouts" className="grid grid-cols-1 md:grid-cols-3 gap-3">
        <div className="soc-card rounded-xl p-4 border-l-4 border-l-cyan-400">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span className="font-mono uppercase tracking-wider">Channel Risk Disparity</span>
            <TrendingUp className="w-4 h-4 text-cyan-400" />
          </div>
          <div className="text-xl md:text-2xl font-extrabold text-white mt-1 tabular-nums">
            Online 0.676% <span className="text-cyan-300">= 15.7x Swipe</span>
          </div>
          <p className="text-xs text-slate-300 mt-1">
            Card-not-present online channels drive disproportionate fraud density, motivating channel-balanced 1:20 stratified ML training.
          </p>
        </div>

        <div className="soc-card rounded-xl p-4 border-l-4 border-l-red-500">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span className="font-mono uppercase tracking-wider">Highest-Risk Category</span>
            <AlertOctagon className="w-4 h-4 text-red-400" />
          </div>
          <div className="text-xl md:text-2xl font-extrabold text-white mt-1 tabular-nums">
            MCC 5732 <span className="text-red-400">= 6.694% Fraud</span>
          </div>
          <p className="text-xs text-slate-300 mt-1">
            Electronics Stores exhibit ~54x the global train fraud baseline (0.1235%), captured via Bayesian-smoothed MCC priors.
          </p>
        </div>

        <div className="soc-card rounded-xl p-4 border-l-4 border-l-purple-400">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span className="font-mono uppercase tracking-wider">Unseen Merchant Exposure</span>
            <Store className="w-4 h-4 text-purple-400" />
          </div>
          <div className="text-xl md:text-2xl font-extrabold text-white mt-1 tabular-nums">
            Cold-Start 0.350% <span className="text-purple-300">= 3.5x Known</span>
          </div>
          <p className="text-xs text-slate-300 mt-1">
            8,930 unseen stores first appearing in 2017–2020 carry 3.5x higher fraud risk than established historical merchants.
          </p>
        </div>
      </section>

      {/* 2. Interactive HDFS Medallion Architecture Flow */}
      <section id="medallion-architecture-flow" className="soc-panel rounded-xl p-5 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="text-base font-bold text-white flex items-center gap-2">
              <Layers className="w-4 h-4 text-cyan-400" />
              Interactive HDFS Medallion Data Lakehouse Flow
            </h2>
            <p className="text-xs text-slate-400">
              Click any Medallion layer to inspect storage layout, data governance controls, and feature engineering contracts
            </p>
          </div>
          <span className="text-xs font-mono px-2.5 py-1 rounded bg-slate-900 text-slate-300 border border-slate-700">
            24,386,900 Total Rows · Zero Data Loss
          </span>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-11 gap-3 items-stretch">
          {MEDALLION_STAGES.map((stage, i) => {
            const isSelected = stage.key === selectedStage
            return (
              <React.Fragment key={stage.key}>
                <button
                  id={`medallion-stage-${stage.key}`}
                  type="button"
                  onClick={() => setSelectedStage(stage.key)}
                  className={`lg:col-span-3 text-left rounded-xl p-4 border transition-all flex flex-col justify-between ${
                    isSelected
                      ? `${stage.color} ring-2 ring-cyan-400/70 shadow-lg`
                      : 'bg-slate-900/70 border-slate-800 hover:border-slate-600 text-slate-200'
                  }`}
                >
                  <div>
                    <div className="flex items-center justify-between gap-2 mb-1.5">
                      <span className={`text-[11px] font-mono font-bold uppercase ${stage.accent}`}>
                        {stage.badge}
                      </span>
                      <Database className={`w-4 h-4 ${stage.accent}`} />
                    </div>
                    <h3 className="text-sm font-bold text-white">{stage.title}</h3>
                    <div className="text-[11px] font-mono text-slate-400 mt-1 truncate">{stage.hdfsPath}</div>
                  </div>

                  <ul className="mt-3 space-y-1 text-xs text-slate-300">
                    {stage.metrics.map((m) => (
                      <li key={m} className="flex items-start gap-1.5">
                        <span className={`mt-1 w-1.5 h-1.5 rounded-full shrink-0 bg-current ${stage.accent}`} />
                        <span>{m}</span>
                      </li>
                    ))}
                  </ul>
                </button>

                {i < MEDALLION_STAGES.length - 1 && (
                  <div className="hidden lg:flex lg:col-span-1 items-center justify-center text-slate-500">
                    <ArrowRight className="w-6 h-6 text-cyan-400/70" />
                  </div>
                )}
              </React.Fragment>
            )
          })}
        </div>

        {/* Active Stage Specification Readout */}
        <div className="rounded-xl bg-slate-950/80 border border-slate-800 p-4 flex flex-col md:flex-row md:items-center justify-between gap-3">
          <div className="space-y-1">
            <div className="text-xs font-mono font-bold text-cyan-300 flex items-center gap-2">
              <Award className="w-4 h-4" />
              {activeStage.title} ({activeStage.hdfsPath})
            </div>
            <p className="text-xs text-slate-300 leading-relaxed">{activeStage.details}</p>
          </div>
        </div>
      </section>

      {/* 3. Chronological 60 / 20 / 20 Split Timeline Bar */}
      <section id="chronological-split-timeline" className="soc-panel rounded-xl p-5 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="text-base font-bold text-white flex items-center gap-2">
              <Calendar className="w-4 h-4 text-cyan-400" />
              Leak-Free Chronological 60 / 20 / 20 Temporal Split (1991 – 2020)
            </h2>
            <p className="text-xs text-slate-400">
              Strict forward-in-time cutoffs prevent future leakage and naturally isolate 8,930 unseen cold-start stores in test_20_stream
            </p>
          </div>
          <span className="text-xs font-mono text-emerald-300">Zero Temporal Leakage</span>
        </div>

        {/* Proportional Segmented Timeline Bar */}
        <div className="w-full h-11 rounded-xl overflow-hidden flex border border-slate-700 font-mono text-xs font-bold shadow-inner">
          <div
            style={{ width: '60%' }}
            className="bg-gradient-to-r from-sky-900/90 to-cyan-800/90 text-cyan-100 flex items-center justify-between px-4 border-r border-slate-950"
          >
            <span>train_60 (60%)</span>
            <span className="hidden sm:inline text-[11px] text-cyan-200">1991 – Jun 2014 (~14.62M rows)</span>
          </div>
          <div
            style={{ width: '20%' }}
            className="bg-gradient-to-r from-amber-900/85 to-amber-800/85 text-amber-100 flex items-center justify-between px-3 border-r border-slate-950"
          >
            <span>val_20 (20%)</span>
            <span className="hidden md:inline text-[11px]">2014–2017</span>
          </div>
          <div
            style={{ width: '20%' }}
            className="bg-gradient-to-r from-purple-900/90 to-rose-900/90 text-purple-100 flex items-center justify-between px-3"
          >
            <span>test_20_stream</span>
            <span className="hidden md:inline text-[11px]">2017–2020</span>
          </div>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-3 gap-3 text-xs pt-1">
          <div className="rounded-lg bg-slate-900/70 border border-slate-800 p-3">
            <div className="font-mono font-bold text-cyan-300">train_60 · 1991 → 2014-06-30</div>
            <p className="text-slate-300 mt-1">
              Fits Bayesian MCC/User/Merchant priors (<code className="text-cyan-200">m=100</code>) and channel-balanced
              1:20 stratified MLlib pipelines.
            </p>
          </div>
          <div className="rounded-lg bg-slate-900/70 border border-slate-800 p-3">
            <div className="font-mono font-bold text-amber-300">val_20 · 2014-07-01 → 2017-05-31</div>
            <p className="text-slate-300 mt-1">
              ~4.97M out-of-time rows used for model selection (<code className="text-amber-200">PR-AUC 0.20784</code>) &
              0.10–0.95 decision threshold sweep.
            </p>
          </div>
          <div className="rounded-lg bg-slate-900/70 border border-purple-500/30 p-3">
            <div className="font-mono font-bold text-purple-300">test_20_stream · 2017-06-01 → 2020</div>
            <p className="text-slate-300 mt-1">
              4,793,778 held-out rows partitioned across <code className="text-purple-200">gateway_1..4</code> (known) +{' '}
              <code className="text-purple-200">gateway_cold_start</code> (8,930 unseen stores).
            </p>
          </div>
        </div>
      </section>

      {/* 4. Full-Resolution EDA Gallery (Charts 01–04) */}
      <section className="space-y-3">
        <div className="flex items-center justify-between">
          <h2 className="text-base font-bold text-white">Phase 1–2 Exploratory Data Analysis Gallery (Charts 01–04)</h2>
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
