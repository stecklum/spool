// Runs before the first paint, even if the application bundle is still loading.
{
  let theme = matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light'
  try {
    const stored = localStorage.getItem('spool-console-theme')
    if (stored === 'light' || stored === 'dark') theme = stored
  } catch { /* Use the system theme when storage is disabled. */ }
  document.documentElement.dataset.theme = theme
}
