import { createContext, useContext, useEffect, useLayoutEffect, useState, type ReactNode } from 'react'
import { Monitor, Moon, Sun } from 'lucide-react'

type Theme = 'light' | 'dark'
type Preference = 'system' | Theme
const storageKey = 'spool-console-theme'
const systemDark = window.matchMedia('(prefers-color-scheme: dark)')

function readPreference(): Preference {
  try {
    const stored = localStorage.getItem(storageKey)
    if (stored === 'light' || stored === 'dark') return stored
  } catch { /* Storage may be disabled. */ }
  return 'system'
}

const ThemeContext = createContext<{
  theme: Theme; preference: Preference; change: (value: Preference) => void
} | null>(null)

export function ThemeProvider({ children }: { children: ReactNode }) {
  const [preference, setPreference] = useState(readPreference)
  const [dark, setDark] = useState(systemDark.matches)
  const theme = preference === 'system' ? (dark ? 'dark' : 'light') : preference

  useLayoutEffect(() => {
    document.documentElement.dataset.theme = theme
  }, [theme])

  useEffect(() => {
    const onSystemChange = () => setDark(systemDark.matches)
    const onStorage = (event: StorageEvent) => {
      if (event.key === storageKey || event.key === null) setPreference(readPreference())
    }
    systemDark.addEventListener('change', onSystemChange)
    window.addEventListener('storage', onStorage)
    return () => {
      systemDark.removeEventListener('change', onSystemChange)
      window.removeEventListener('storage', onStorage)
    }
  }, [])

  function change(value: Preference) {
    setPreference(value)
    try {
      if (value === 'system') localStorage.removeItem(storageKey)
      else localStorage.setItem(storageKey, value)
    } catch { /* The choice still applies to this tab. */ }
  }

  return <ThemeContext value={{ theme, preference, change }}>{children}</ThemeContext>
}

export function useTheme() {
  const context = useContext(ThemeContext)
  if (!context) throw new Error('ThemeProvider is required')
  return context
}

export function ThemePicker() {
  const { preference, change } = useTheme()
  const Icon = { system: Monitor, light: Sun, dark: Moon }[preference]
  return <label className="theme-picker">
    <span>Theme</span>
    <Icon aria-hidden size={16} />
    <select aria-label="Theme" value={preference} onChange={event => change(event.target.value as Preference)}>
      <option value="system">System</option>
      <option value="light">Light</option>
      <option value="dark">Dark</option>
    </select>
  </label>
}
