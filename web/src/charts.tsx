import { useEffect, useRef, useState } from 'react'
import * as echarts from 'echarts/core'
import { BarChart, LineChart, type BarSeriesOption, type LineSeriesOption } from 'echarts/charts'
import { AriaComponent, GridComponent, TooltipComponent } from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import type { TooltipComponentFormatterCallbackParams } from 'echarts'
import type { Point } from './api/contracts'
import { number, timestamp } from './formatting'
import type { Series } from './series'
import { useTheme } from './theme'

echarts.use([BarChart, LineChart, AriaComponent, GridComponent, TooltipComponent, CanvasRenderer])
const seriesColor = (index: number) => `--series-${index + 1}`
const axisTime = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit' })
const intervalTime = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit' })
const intervalLabel = (start: number, interval: number) => `${timestamp(start)} – ${intervalTime.format(start + interval)}`

export default function Chart({ title, description, series, points, cadence = 5000, bounds, loading, bucketMs, peakIntervalMs, embedded }: {
  title: string; description: string; series: Series[]; points: (Point & { incomplete?: boolean })[]; cadence?: number;
  bounds?: readonly [number, number]; loading?: boolean; bucketMs?: number; peakIntervalMs?: number; embedded?: boolean;
}) {
  const element = useRef<HTMLDivElement>(null)
  const instance = useRef<echarts.EChartsType | null>(null)
  const { theme } = useTheme()
  const [hidden, setHidden] = useState<string[]>([])
  const [tableOpen, setTableOpen] = useState(false)
  const selectedCount = series.filter(item => !hidden.includes(item.key)).length
  const hasData = points.some(point => series.some(({ key }) => point.values[key] != null))
  const tableInterval = bucketMs ?? peakIntervalMs
  const showCoverage = hasData && bucketMs != null && points.some(point => point.incomplete)
  useEffect(() => {
    if (!hasData || !element.current) return
    const chart = echarts.init(element.current)
    instance.current = chart
    const observer = new ResizeObserver(() => chart.resize())
    observer.observe(element.current)
    return () => { observer.disconnect(); chart.dispose(); instance.current = null }
  }, [hasData])
  useEffect(() => {
    if (!instance.current) return
    // Canvas needs resolved colors. Keep series tied to their legend positions when hidden.
    const styles = getComputedStyle(document.documentElement)
    const color = (name: string) => styles.getPropertyValue(name).trim()
    const colors = series.map((_, index) => color(seriesColor(index)))
    const axisLabel = { color: color('--muted'), fontSize: 10 }
    const axisLine = { lineStyle: { color: color('--control-line') } }
    const tooltip = {
      trigger: 'axis', confine: true, backgroundColor: color('--surface'), borderColor: color('--control-line'),
      textStyle: { color: color('--text') }, shadowColor: color('--shadow'),
    }
    const first = points[0]?.timeMs
    const last = points.at(-1)?.timeMs
    const loneSample = first != null && first === last
    const formatValue = (value: unknown) => typeof value === 'number' ? number.format(value) : 'No sample'
    instance.current.setOption({
      animation: false,
      darkMode: theme === 'dark',
      aria: { enabled: true, label: { description: `${title}. ${description}` } },
      grid: { left: 48, top: 12, right: 20, bottom: 32, outerBoundsMode: 'same' },
      tooltip: bucketMs ? {
        ...tooltip, renderMode: 'richText', axisPointer: { type: 'shadow', shadowStyle: { color: color('--hover') } },
        formatter: (items: TooltipComponentFormatterCallbackParams) => {
          const point = points[(Array.isArray(items) ? items[0] : items)?.dataIndex]
          if (!point) return ''
          const rows = series.filter(item => !hidden.includes(item.key))
            .map(({ key, label }) => `${label}: ${formatValue(point.values[key])}`)
          return [intervalLabel(point.timeMs, bucketMs), ...(point.incomplete ? ['Incomplete samples'] : []), ...rows].join('\n')
        },
      } : { ...tooltip, axisPointer: { lineStyle: { color: color('--scrollbar') } }, valueFormatter: formatValue },
      xAxis: bucketMs ? {
        type: 'category', data: points.map(point => String(point.timeMs)),
        axisLabel: { ...axisLabel, formatter: (value: string) => axisTime.format(Number(value)), hideOverlap: true },
        axisTick: { alignWithLabel: true }, axisLine,
      } : { type: 'time', axisLabel, axisLine,
        min: bounds?.[0] ?? (loneSample ? first - cadence : 'dataMin'),
        max: bounds?.[1] ?? (loneSample ? last + cadence : 'dataMax') },
      yAxis: { type: 'value', min: 0, minInterval: bucketMs ? 1 : undefined, splitNumber: 4, axisLabel,
        splitLine: { lineStyle: { color: color('--line'), type: 'dashed' } } },
      series: series.flatMap<BarSeriesOption | LineSeriesOption>((item, index) => {
        if (hidden.includes(item.key)) return []
        if (bucketMs) return [{
          id: item.key, name: item.label, type: 'bar', barMaxWidth: 24,
          data: points.map(point => point.values[item.key] ?? '-'),
          itemStyle: { color: colors[index] },
        }]
        const data: { value: (number | null)[]; symbol: 'circle' | 'none' }[] = []
        points.forEach((point, position) => {
          const prior = points[position - 1]
          const next = points[position + 1]
          const gapBefore = !prior || point.timeMs - prior.timeMs > cadence * 2.5
          const gapAfter = !next || next.timeMs - point.timeMs > cadence * 2.5
          if (prior && gapBefore) data.push({ value: [point.timeMs - 1, null], symbol: 'none' })
          const isolated = (gapBefore || prior?.values[item.key] == null) && (gapAfter || next?.values[item.key] == null)
          data.push({ value: [point.timeMs, point.values[item.key] ?? null],
            symbol: isolated || points.length < 5 ? 'circle' : 'none' })
        })
        return [{ id: item.key, name: item.label, type: 'line', data, connectNulls: false,
          showSymbol: true, showAllSymbol: true, symbolSize: 5, lineStyle: { width: 2, color: colors[index] },
          itemStyle: { color: colors[index] }, areaStyle: index === 0 ? { opacity: 0.08 } : undefined }]
      }),
    }, { replaceMerge: ['series'] })
  }, [theme, title, description, series, points, cadence, bounds, hasData, hidden, bucketMs])
  return <section className={embedded ? 'chart chart-embedded' : 'panel chart'} aria-label={title}>
    <header>{!embedded && <h2>{title}</h2>}<p>{description}</p>
      {peakIntervalMs && <p>Highest observed value per {number.format(peakIntervalMs / 1000)}-second interval.</p>}
    </header>
    {hasData && <div className="chart-legend" role="group" aria-label={`${title} series`}>
      {series.map((item, index) => {
        const visible = !hidden.includes(item.key)
        const latest = points.at(-1)?.values[item.key]
        return <button type="button" key={item.key} aria-pressed={visible} disabled={visible && selectedCount === 1}
          style={{ color: `var(${seriesColor(index)})` }} onClick={() => setHidden(previous => visible
            ? [...previous, item.key] : previous.filter(key => key !== item.key))}>
          <span className="chart-swatch" aria-hidden /><span>{item.label}</span>
          {!bucketMs && latest != null && <strong>{number.format(latest)}</strong>}
        </button>
      })}
    </div>}
    {hasData ? <div ref={element} className="chart-surface" role="img" aria-label={`${title} time series`} />
      : <div className="chart-surface empty">{loading ? 'Loading samples…' : 'No samples in this time range.'}</div>}
    {showCoverage && <div className="chart-coverage">
      <div className="coverage-track" aria-hidden>{points.map(point =>
        <span key={point.timeMs} className={point.incomplete ? 'coverage-gap' : undefined} />)}</div>
      <span>Shaded intervals have incomplete samples.</span>
    </div>}
    {hasData && <details className="sample-details" onToggle={event => setTableOpen(event.currentTarget.open)}>
      <summary>{bucketMs ? 'View interval data' : 'Recent samples'}</summary>{tableOpen && <div className="table-wrap">
      <table><thead><tr><th>{tableInterval ? 'Interval' : 'Time'}</th>{series.map(item => <th key={item.key}>{item.label}</th>)}
        {showCoverage && <th>Coverage</th>}</tr></thead>
        <tbody>{(bucketMs ? points.slice() : points.slice(-8)).reverse().map(point => <tr key={point.timeMs}>
          <td>{tableInterval ? intervalLabel(point.timeMs, tableInterval) : new Date(point.timeMs).toLocaleTimeString()}</td>
          {series.map(item => <td key={item.key}>{point.values[item.key] == null ? '—' : number.format(point.values[item.key]!)}</td>)}
          {showCoverage && <td>{point.incomplete ? 'Incomplete' : 'Available'}</td>}
        </tr>)}</tbody></table></div>}
    </details>}
  </section>
}
