import React, { useEffect, useState } from 'react'
import { X, ZoomIn, ZoomOut, ChevronLeft, ChevronRight, ExternalLink, Maximize2 } from 'lucide-react'

export function ChartGalleryCard({ chart, onOpen }) {
  if (!chart) return null
  return (
    <article
      id={`chart-card-${chart.id}`}
      onClick={() => onOpen(chart)}
      className="soc-panel rounded-xl overflow-hidden group cursor-pointer transition-all duration-200 hover:border-cyan-500/60 flex flex-col"
    >
      <div className="px-4 py-3 border-b border-slate-800/80 flex items-start justify-between gap-3 bg-slate-900/60">
        <div>
          <div className="flex items-center gap-2 mb-1">
            <span className="text-[11px] font-mono font-semibold uppercase tracking-wider px-2 py-0.5 rounded bg-slate-800 text-cyan-300 border border-slate-700">
              {chart.phase}
            </span>
            <span className="text-[11px] font-mono text-slate-400 projector-hide">
              {chart.filename}
            </span>
          </div>
          <h3 className="text-sm font-semibold text-slate-100 group-hover:text-cyan-200 transition-colors">
            {chart.title}
          </h3>
        </div>
        <button
          type="button"
          aria-label={`Zoom ${chart.title}`}
          className="p-1.5 rounded-lg bg-slate-800/80 text-slate-300 group-hover:bg-cyan-500/20 group-hover:text-cyan-300 border border-slate-700/70 shrink-0 transition-colors"
        >
          <Maximize2 className="w-4 h-4" />
        </button>
      </div>

      <div className="relative bg-slate-950/90 p-3 flex items-center justify-center min-h-[240px]">
        <img
          src={chart.url}
          alt={chart.title}
          loading="lazy"
          className="w-full h-auto max-h-[420px] object-contain rounded bg-white/95 p-1.5 transition-transform duration-200 group-hover:scale-[1.01]"
        />
        <div className="absolute bottom-4 right-4 opacity-0 group-hover:opacity-100 transition-opacity px-2.5 py-1 rounded-md bg-slate-950/90 border border-cyan-500/40 text-xs font-medium text-cyan-300 flex items-center gap-1.5 shadow-lg">
          <ZoomIn className="w-3.5 h-3.5" />
          Click to inspect full resolution
        </div>
      </div>

      <div className="px-4 py-2.5 border-t border-slate-800/70 bg-slate-900/40 text-xs text-slate-300 leading-relaxed">
        {chart.subtitle}
      </div>
    </article>
  )
}

export default function LightboxModal({ chart, charts = [], onClose, onSelect }) {
  const [zoomed, setZoomed] = useState(false)

  useEffect(() => {
    setZoomed(false)
  }, [chart?.id])

  useEffect(() => {
    if (!chart) return undefined
    const idx = charts.findIndex((c) => c.id === chart.id)
    const handleKey = (e) => {
      if (e.key === 'Escape') onClose()
      if (e.key === 'ArrowRight' && idx >= 0 && idx < charts.length - 1) {
        onSelect(charts[idx + 1])
      }
      if (e.key === 'ArrowLeft' && idx > 0) {
        onSelect(charts[idx - 1])
      }
    }
    window.addEventListener('keydown', handleKey)
    return () => window.removeEventListener('keydown', handleKey)
  }, [chart, charts, onClose, onSelect])

  if (!chart) return null

  const idx = charts.findIndex((c) => c.id === chart.id)
  const hasPrev = idx > 0
  const hasNext = idx >= 0 && idx < charts.length - 1

  return (
    <div
      id="chart-lightbox-modal"
      role="dialog"
      aria-modal="true"
      aria-label={chart.title}
      onClick={onClose}
      className="fixed inset-0 z-50 bg-black/90 backdrop-blur-sm flex flex-col justify-between p-4 md:p-6"
    >
      {/* Header Bar */}
      <div
        onClick={(e) => e.stopPropagation()}
        className="flex flex-wrap items-center justify-between gap-4 bg-slate-900/95 border border-slate-700/80 rounded-xl px-4 py-3 shadow-2xl"
      >
        <div>
          <div className="flex items-center gap-2">
            <span className="text-xs font-mono font-semibold px-2 py-0.5 rounded bg-cyan-500/15 text-cyan-300 border border-cyan-500/30">
              {chart.phase} · Chart {chart.id} / 09
            </span>
            <span className="text-xs font-mono text-slate-400">{chart.filename}</span>
          </div>
          <h2 className="text-base md:text-lg font-bold text-white mt-0.5">{chart.title}</h2>
        </div>

        <div className="flex items-center gap-2">
          <button
            id="lightbox-zoom-toggle"
            type="button"
            onClick={() => setZoomed((z) => !z)}
            className="px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-200 text-xs font-medium border border-slate-700 flex items-center gap-1.5"
          >
            {zoomed ? <ZoomOut className="w-4 h-4" /> : <ZoomIn className="w-4 h-4" />}
            {zoomed ? 'Fit Screen' : '1:1 Native Zoom'}
          </button>
          <a
            href={chart.url}
            target="_blank"
            rel="noreferrer"
            className="px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-200 text-xs font-medium border border-slate-700 flex items-center gap-1.5"
          >
            <ExternalLink className="w-3.5 h-3.5" />
            Raw PNG
          </a>
          <button
            id="lightbox-close-btn"
            type="button"
            onClick={onClose}
            className="p-1.5 rounded-lg bg-rose-500/20 hover:bg-rose-500/30 text-rose-200 border border-rose-500/40"
            aria-label="Close lightbox"
          >
            <X className="w-5 h-5" />
          </button>
        </div>
      </div>

      {/* Main Canvas */}
      <div
        onClick={(e) => e.stopPropagation()}
        className="relative flex-1 my-3 overflow-auto flex items-center justify-center rounded-xl bg-slate-950/80 border border-slate-800 p-4"
      >
        {hasPrev && (
          <button
            id="lightbox-prev-btn"
            type="button"
            onClick={() => onSelect(charts[idx - 1])}
            className="fixed left-6 top-1/2 -translate-y-1/2 z-10 p-2.5 rounded-full bg-slate-900/95 hover:bg-cyan-500/20 text-white border border-slate-700 shadow-xl"
            aria-label="Previous chart"
          >
            <ChevronLeft className="w-6 h-6" />
          </button>
        )}

        <img
          src={chart.url}
          alt={chart.title}
          onClick={() => setZoomed((z) => !z)}
          className={`rounded-lg bg-white p-2 shadow-2xl cursor-zoom-in transition-all ${
            zoomed ? 'max-w-none w-auto h-auto cursor-zoom-out' : 'max-h-[76vh] max-w-full object-contain'
          }`}
        />

        {hasNext && (
          <button
            id="lightbox-next-btn"
            type="button"
            onClick={() => onSelect(charts[idx + 1])}
            className="fixed right-6 top-1/2 -translate-y-1/2 z-10 p-2.5 rounded-full bg-slate-900/95 hover:bg-cyan-500/20 text-white border border-slate-700 shadow-xl"
            aria-label="Next chart"
          >
            <ChevronRight className="w-6 h-6" />
          </button>
        )}
      </div>

      {/* Footer Caption */}
      <div
        onClick={(e) => e.stopPropagation()}
        className="bg-slate-900/95 border border-slate-800 rounded-xl px-4 py-2.5 flex flex-wrap items-center justify-between gap-2 text-xs text-slate-300"
      >
        <span>{chart.subtitle}</span>
        <span className="font-mono text-slate-400">Use ← / → arrows to cycle charts · ESC to close</span>
      </div>
    </div>
  )
}
