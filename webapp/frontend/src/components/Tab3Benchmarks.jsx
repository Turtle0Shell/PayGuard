import React, { useMemo, useState } from 'react'
import { Zap, Shuffle, CheckCircle2, ArrowUpDown, Filter, Layers } from 'lucide-react'
import {
  ResponsiveContainer,
  BarChart,
  Bar,
  CartesianGrid,
  XAxis,
  YAxis,
  Tooltip,
  Cell,
} from 'recharts'
import { ChartGalleryCard } from './LightboxModal'

const SCALE_FILTERS = ['ALL', '100k', '1m', '5m', '24.4m']

const ENGINE_COLORS = {
  'PySpark DataFrame (Silver Parquet)': '#10b981',
  'PySpark DataFrame (CSV)': '#38bdf8',
  'PySpark RDD (CSV)': '#f59e0b',
  'Pandas (Local)': '#94a3b8',
  'Hadoop MapReduce (Combiner)': '#f43f5e',
  'Hadoop MapReduce (No Combiner)': '#be123c',
}

export default function Tab3Benchmarks({ benchmarks = [], charts = [], onOpenChart }) {
  const [scaleFilter, setScaleFilter] = useState('ALL')
  const [sortField, setSortField] = useState('rows')
  const [sortAsc, setSortAsc] = useState(true)

  const phaseCharts = charts.filter((c) => ['05', '06'].includes(c.id))

  // Compute baseline MapReduce runtime per scale for dynamic speedup badge in table
  const mrBaselineByScale = useMemo(() => {
    const map = {}
    benchmarks.forEach((b) => {
      if (b.engine === 'Hadoop MapReduce (Combiner)') {
        map[b.scale_label] = Number(b.elapsed_sec || 0)
      }
    })
    return map
  }, [benchmarks])

  const filteredRows = useMemo(() => {
    const rows = benchmarks
      .filter((b) => (scaleFilter === 'ALL' ? true : b.scale_label === scaleFilter))
      .map((b) => {
        const mrSec = mrBaselineByScale[b.scale_label]
        const speedup = mrSec && b.elapsed_sec > 0 ? mrSec / b.elapsed_sec : null
        return { ...b, speedup_vs_mr: speedup }
      })

    rows.sort((a, b) => {
      const av = a[sortField]
      const bv = b[sortField]
      if (typeof av === 'string') {
        return sortAsc ? av.localeCompare(bv) : bv.localeCompare(av)
      }
      return sortAsc ? Number(av || 0) - Number(bv || 0) : Number(bv || 0) - Number(av || 0)
    })
    return rows
  }, [benchmarks, scaleFilter, sortField, sortAsc, mrBaselineByScale])

  const fullScaleChartData = useMemo(() => {
    const targetScale = scaleFilter === 'ALL' ? '24.4m' : scaleFilter
    return benchmarks
      .filter((b) => b.scale_label === targetScale)
      .sort((a, b) => a.elapsed_sec - b.elapsed_sec)
  }, [benchmarks, scaleFilter])

  const toggleSort = (field) => {
    if (sortField === field) {
      setSortAsc((v) => !v)
    } else {
      setSortField(field)
      setSortAsc(true)
    }
  }

  return (
    <div className="space-y-5">
      {/* 1. Headline KPI Cards */}
      <section id="phase3-headline-kpis" className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-3">
        <div className="soc-card rounded-xl p-4 border-l-4 border-l-emerald-400">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span className="font-mono uppercase">Peak Full-Dataset Speedup</span>
            <Zap className="w-4 h-4 text-emerald-400" />
          </div>
          <div className="text-2xl font-extrabold font-mono tabular-nums text-emerald-300 mt-1">
            50.79x Speedup
          </div>
          <p className="text-xs text-slate-300 mt-1">
            PySpark DataFrame Silver Parquet (<strong className="text-white">1.69s</strong>) vs. Hadoop MapReduce (
            <strong className="text-white">85.84s</strong>) on 24.39M rows.
          </p>
        </div>

        <div className="soc-card rounded-xl p-4 border-l-4 border-l-cyan-400">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span className="font-mono uppercase">MapReduce Combiner Impact</span>
            <Shuffle className="w-4 h-4 text-cyan-400" />
          </div>
          <div className="text-2xl font-extrabold font-mono tabular-nums text-cyan-300 mt-1">
            99.98% Shuffle Cut
          </div>
          <p className="text-xs text-slate-300 mt-1">
            Local map-side Combiner pre-aggregates keys before network shuffle, slashing spilled & shuffled records by 99.98%.
          </p>
        </div>

        <div className="soc-card rounded-xl p-4 border-l-4 border-l-amber-400">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span className="font-mono uppercase">Cross-Engine Correctness</span>
            <CheckCircle2 className="w-4 h-4 text-amber-400" />
          </div>
          <div className="text-2xl font-extrabold font-mono tabular-nums text-amber-200 mt-1">
            281 / 281 Exact Parity
          </div>
          <p className="text-xs text-slate-300 mt-1">
            100% numerical group & aggregate parity verified across Hadoop MapReduce, PySpark RDD, PySpark DataFrame, and Pandas.
          </p>
        </div>

        <div className="soc-card rounded-xl p-4 border-l-4 border-l-sky-400">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span className="font-mono uppercase">Storage Format Gain (24.4M)</span>
            <Layers className="w-4 h-4 text-sky-400" />
          </div>
          <div className="text-2xl font-extrabold font-mono tabular-nums text-sky-300 mt-1">
            4.81x Parquet vs CSV
          </div>
          <p className="text-xs text-slate-300 mt-1">
            Columnar projection + dictionary pruning drops PySpark 24.4M scan from <strong className="text-white">8.13s</strong> (CSV) to{' '}
            <strong className="text-white">1.69s</strong> (Parquet).
          </p>
        </div>
      </section>

      {/* 2. Interactive Filterable/Sortable Benchmark Table + Recharts Comparison */}
      <section className="grid grid-cols-1 xl:grid-cols-12 gap-4">
        <div id="phase3-benchmark-table-panel" className="xl:col-span-7 soc-panel rounded-xl p-4 space-y-3">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div>
              <h2 className="text-sm font-bold text-white">
                Distributed Engine Benchmark Matrix (<code className="text-cyan-300">phase3_benchmark_results.csv</code>)
              </h2>
              <p className="text-xs text-slate-400 projector-hide">
                Filter by dataset scale (100k → 24.4m) and click column headers to sort
              </p>
            </div>

            <div className="flex flex-wrap items-center gap-1.5">
              <Filter className="w-3.5 h-3.5 text-cyan-400 mr-1" />
              {SCALE_FILTERS.map((sc) => (
                <button
                  key={sc}
                  id={`benchmark-scale-${sc.replace('.', '_')}`}
                  type="button"
                  onClick={() => setScaleFilter(sc)}
                  className={`px-2.5 py-1 rounded-md text-xs font-mono font-bold border transition-colors ${
                    scaleFilter === sc
                      ? 'bg-cyan-500/20 text-cyan-200 border-cyan-400'
                      : 'bg-slate-900 text-slate-300 border-slate-700 hover:border-slate-500'
                  }`}
                >
                  {sc}
                </button>
              ))}
            </div>
          </div>

          <div className="overflow-x-auto rounded-lg border border-slate-800 bg-slate-950/70">
            <table className="w-full text-left border-collapse text-xs">
              <thead className="bg-slate-900/95 text-slate-300 font-mono text-[11px] uppercase border-b border-slate-800">
                <tr>
                  <th
                    onClick={() => toggleSort('engine')}
                    className="py-2.5 px-3 cursor-pointer hover:text-cyan-300 select-none"
                  >
                    <span className="inline-flex items-center gap-1">
                      Engine <ArrowUpDown className="w-3 h-3" />
                    </span>
                  </th>
                  <th
                    onClick={() => toggleSort('rows')}
                    className="py-2.5 px-2.5 cursor-pointer hover:text-cyan-300 select-none text-right"
                  >
                    <span className="inline-flex items-center gap-1">
                      Scale / Rows <ArrowUpDown className="w-3 h-3" />
                    </span>
                  </th>
                  <th
                    onClick={() => toggleSort('elapsed_sec')}
                    className="py-2.5 px-2.5 cursor-pointer hover:text-cyan-300 select-none text-right"
                  >
                    <span className="inline-flex items-center gap-1">
                      Runtime (s) <ArrowUpDown className="w-3 h-3" />
                    </span>
                  </th>
                  <th
                    onClick={() => toggleSort('speedup_vs_mr')}
                    className="py-2.5 px-2.5 cursor-pointer hover:text-cyan-300 select-none text-right"
                  >
                    <span className="inline-flex items-center gap-1">
                      vs. MapReduce <ArrowUpDown className="w-3 h-3" />
                    </span>
                  </th>
                  <th className="py-2.5 px-3">Execution Notes</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/60">
                {filteredRows.map((row, idx) => {
                  const isChampion = row.engine === 'PySpark DataFrame (Silver Parquet)'
                  return (
                    <tr
                      key={`${row.engine}-${row.scale_label}-${idx}`}
                      className={`hover:bg-slate-800/50 ${isChampion ? 'bg-emerald-950/25' : ''}`}
                    >
                      <td className="py-2.5 px-3 font-semibold text-slate-100">
                        <div className="flex items-center gap-2">
                          <span
                            className="w-2.5 h-2.5 rounded-full shrink-0"
                            style={{ backgroundColor: ENGINE_COLORS[row.engine] || '#38bdf8' }}
                          />
                          <span>{row.engine}</span>
                        </div>
                      </td>
                      <td className="py-2.5 px-2.5 font-mono tabular-nums text-right text-slate-300 whitespace-nowrap">
                        <span className="px-1.5 py-0.5 rounded bg-slate-800 text-cyan-300 mr-1.5">
                          {row.scale_label}
                        </span>
                        {Number(row.rows).toLocaleString()}
                      </td>
                      <td className="py-2.5 px-2.5 font-mono font-bold tabular-nums text-right text-white whitespace-nowrap">
                        {Number(row.elapsed_sec).toFixed(3)}s
                      </td>
                      <td className="py-2.5 px-2.5 font-mono tabular-nums text-right whitespace-nowrap">
                        {row.speedup_vs_mr ? (
                          <span
                            className={`px-2 py-0.5 rounded font-bold ${
                              row.speedup_vs_mr >= 10
                                ? 'bg-emerald-500/20 text-emerald-300 border border-emerald-500/40'
                                : row.speedup_vs_mr > 1.05
                                  ? 'text-cyan-300'
                                  : 'text-slate-400'
                            }`}
                          >
                            {row.speedup_vs_mr.toFixed(2)}x
                          </span>
                        ) : (
                          '—'
                        )}
                      </td>
                      <td className="py-2.5 px-3 text-slate-400">{row.notes}</td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
          </div>
        </div>

        {/* Interactive Runtime Comparison Chart */}
        <div className="xl:col-span-5 soc-panel rounded-xl p-4 flex flex-col justify-between">
          <div>
            <h2 className="text-sm font-bold text-white">
              Wall-Clock Runtime Comparison ({scaleFilter === 'ALL' ? '24.4m Full Scale' : `${scaleFilter} Scale`})
            </h2>
            <p className="text-xs text-slate-400 mb-3">
              Lower elapsed seconds is faster · Silver Parquet achieves sub-2-second aggregation across 24.39M rows
            </p>
          </div>

          <div className="h-[320px] w-full">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart
                data={fullScaleChartData}
                layout="vertical"
                margin={{ top: 8, right: 24, left: 10, bottom: 8 }}
              >
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis type="number" stroke="#94a3b8" fontSize={11} unit="s" />
                <YAxis
                  type="category"
                  dataKey="engine"
                  width={175}
                  stroke="#cbd5e1"
                  fontSize={11}
                />
                <Tooltip
                  contentStyle={{
                    backgroundColor: '#090f1d',
                    borderColor: '#334155',
                    borderRadius: '0.5rem',
                    fontSize: '12px',
                  }}
                  formatter={(v) => [`${Number(v).toFixed(3)} sec`, 'Elapsed Runtime']}
                />
                <Bar dataKey="elapsed_sec" radius={[0, 6, 6, 0]}>
                  {fullScaleChartData.map((entry, index) => (
                    <Cell key={`cell-${index}`} fill={ENGINE_COLORS[entry.engine] || '#38bdf8'} />
                  ))}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>
      </section>

      {/* 3. Full-Resolution Charts 05–06 */}
      <section className="space-y-3">
        <div className="flex items-center justify-between">
          <h2 className="text-base font-bold text-white">Phase 3 Scalability & Combiner Visual Proofs (Charts 05–06)</h2>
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
