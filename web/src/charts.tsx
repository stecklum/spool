import { useEffect, useRef } from 'react'
import * as echarts from 'echarts/core'
import { LineChart } from 'echarts/charts'
import { AriaComponent, GridComponent, LegendComponent, TooltipComponent } from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import type { Point } from './api'
import { number } from './api'

echarts.use([LineChart, AriaComponent, GridComponent, LegendComponent, TooltipComponent, CanvasRenderer])
import type { Series } from './series'
const colors = ['#078c78', '#4b61ce', '#b86b16', '#c14457', '#46636f']

export default function Chart({ title, description, series, points, cadence = 5000 }: {
  title: string; description: string; series: Series[]; points: Point[]; cadence?: number
}) {
  const element = useRef<HTMLDivElement>(null)
  const instance = useRef<echarts.EChartsType | null>(null)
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
    const timestamps = points.map(point => point.timeMs)
    instance.current.setOption({
      animation: false,
      aria: { enabled: true, label: { description: `${title}. ${description}` } },
      color: colors,
      grid: { left: 50, top: 38, right: 20, bottom: 36 },
      tooltip: { trigger: 'axis', confine: true, valueFormatter: (value: unknown) =>
        typeof value === 'number' ? number.format(value) : 'No sample' },
      legend: { top: 4, left: 4, textStyle: { color: '#526269', fontSize: 11 } },
      xAxis: { type: 'time', axisLabel: { color: '#627277', fontSize: 10 }, axisLine: { lineStyle: { color: '#d8e2df' } },
        min: timestamps[0] === timestamps.at(-1) ? timestamps[0] - cadence : undefined,
        max: timestamps[0] === timestamps.at(-1) ? timestamps[0] + cadence : undefined },
      yAxis: { type: 'value', min: 0, splitNumber: 4, axisLabel: { color: '#627277', fontSize: 10 },
        splitLine: { lineStyle: { color: '#e5ecea', type: 'dashed' } } },
      series: series.map((item, index) => {
        const data: (number | null)[][] = []
        points.forEach((point, position) => {
          const prior = points[position - 1]
          if (prior && point.timeMs - prior.timeMs > cadence * 2.5) data.push([point.timeMs - 1, null])
          data.push([point.timeMs, point.values[item.key] ?? null])
        })
        return { name: item.label, type: 'line', data, connectNulls: false, symbol: 'circle',
          showSymbol: data.length < 5, symbolSize: 5, lineStyle: { width: 2 },
          areaStyle: index === 0 ? { opacity: 0.07 } : undefined }
      }),
    }, true)
  }, [title, description, series, points, cadence, hasData])
  return <section className="panel chart" aria-label={title}>
    <header><h2>{title}</h2><p>{description}</p></header>
    {hasData ? <div ref={element} className="chart-surface" role="img" aria-label={`${title} time series`} />
      : <div className="chart-surface empty">Waiting for samples</div>}
    {hasData && <details className="sample-details"><summary>Recent samples</summary><div className="table-wrap">
      <table><thead><tr><th>Time</th>{series.map(item => <th key={item.key}>{item.label}</th>)}</tr></thead>
        <tbody>{points.slice(-8).reverse().map(point => <tr key={point.timeMs}>
          <td>{new Date(point.timeMs).toLocaleTimeString()}</td>
          {series.map(item => <td key={item.key}>{point.values[item.key] == null ? '—' : number.format(point.values[item.key]!)}</td>)}
        </tr>)}</tbody></table></div>
    </details>}
  </section>
}

