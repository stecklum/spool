import { useEffect, useRef, useState } from 'react'
import * as echarts from 'echarts/core'
import { LineChart } from 'echarts/charts'
import { AriaComponent, GridComponent, TooltipComponent } from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import type { Point } from './api'
import { number } from './api'
import type { Series } from './series'

echarts.use([LineChart, AriaComponent, GridComponent, TooltipComponent, CanvasRenderer])
const colors = ['#007f70', '#4158bf', '#a76216', '#a83555', '#486474']

export default function Chart({ title, description, series, points, cadence = 5000, bounds, loading }: {
  title: string; description: string; series: Series[]; points: Point[]; cadence?: number;
  bounds?: readonly [number, number]; loading?: boolean;
}) {
  const element = useRef<HTMLDivElement>(null)
  const instance = useRef<echarts.EChartsType | null>(null)
  const [hidden, setHidden] = useState<string[]>([])
  const selectedCount = series.filter(item => !hidden.includes(item.key)).length
  const hasData = points.some(point => series.some(({ key }) => point.values[key] != null))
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
    const first = points[0]?.timeMs
    const last = points.at(-1)?.timeMs
    const loneSample = first != null && first === last
    instance.current.setOption({
      animation: false,
      aria: { enabled: true, label: { description: `${title}. ${description}` } },
      grid: { left: 48, top: 12, right: 20, bottom: 32, outerBoundsMode: 'same' },
      tooltip: { trigger: 'axis', confine: true, valueFormatter: (value: unknown) =>
        typeof value === 'number' ? number.format(value) : 'No sample' },
      xAxis: { type: 'time', axisLabel: { color: '#627277', fontSize: 10 }, axisLine: { lineStyle: { color: '#d8e2df' } },
        min: bounds?.[0] ?? (loneSample ? first - cadence : 'dataMin'),
        max: bounds?.[1] ?? (loneSample ? last + cadence : 'dataMax') },
      yAxis: { type: 'value', min: 0, splitNumber: 4, axisLabel: { color: '#627277', fontSize: 10 },
        splitLine: { lineStyle: { color: '#e5ecea', type: 'dashed' } } },
      series: series.flatMap((item, index) => {
        if (hidden.includes(item.key)) return []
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
  }, [title, description, series, points, cadence, bounds, hasData, hidden])
  return <section className="panel chart" aria-label={title}>
    <header><h2>{title}</h2><p>{description}</p></header>
    {hasData && <div className="chart-legend" role="group" aria-label={`${title} series`}>
      {series.map((item, index) => {
        const visible = !hidden.includes(item.key)
        const latest = points.at(-1)?.values[item.key]
        return <button type="button" key={item.key} aria-pressed={visible} disabled={visible && selectedCount === 1}
          style={{ color: colors[index] }} onClick={() => setHidden(previous => visible
            ? [...previous, item.key] : previous.filter(key => key !== item.key))}>
          <span className="chart-swatch" aria-hidden /><span>{item.label}</span>
          {latest != null && <strong>{number.format(latest)}</strong>}
        </button>
      })}
    </div>}
    {hasData ? <div ref={element} className="chart-surface" role="img" aria-label={`${title} time series`} />
      : <div className="chart-surface empty">{loading ? 'Loading samples…' : 'No samples in this time range.'}</div>}
    {hasData && <details className="sample-details"><summary>Recent samples</summary><div className="table-wrap">
      <table><thead><tr><th>Time</th>{series.map(item => <th key={item.key}>{item.label}</th>)}</tr></thead>
        <tbody>{points.slice(-8).reverse().map(point => <tr key={point.timeMs}>
          <td>{new Date(point.timeMs).toLocaleTimeString()}</td>
          {series.map(item => <td key={item.key}>{point.values[item.key] == null ? '—' : number.format(point.values[item.key]!)}</td>)}
        </tr>)}</tbody></table></div>
    </details>}
  </section>
}
