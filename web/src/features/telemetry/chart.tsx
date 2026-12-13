import { lazy } from 'react'

export const Chart = lazy(() => import('../../charts'))
const rangeChoices = [[15, '15 minutes'], [60, '1 hour'], [360, '6 hours'], [1440, '24 hours']] as const

export function Range({ minutes, change }: { minutes: number; change: (minutes: number) => void }) {
  return <select aria-label="Chart time range" className="range" value={minutes} onChange={event => change(Number(event.target.value))}>
    {rangeChoices.map(([value, name]) => <option value={value} key={value}>{name}</option>)}
  </select>
}
