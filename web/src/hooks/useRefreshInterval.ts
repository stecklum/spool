import { useEffect } from 'react'

export function useRefreshInterval(refresh: () => void, interval: number, enabled = true) {
  useEffect(() => {
    if (!enabled) return
    const refreshVisible = () => { if (!document.hidden) refresh() }
    const timer = window.setInterval(refreshVisible, interval)
    document.addEventListener('visibilitychange', refreshVisible)
    return () => {
      window.clearInterval(timer)
      document.removeEventListener('visibilitychange', refreshVisible)
    }
  }, [refresh, interval, enabled])
}
