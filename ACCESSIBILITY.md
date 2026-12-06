# Accessibility

SPOOL aims to make the broker console and its documentation usable with a keyboard and assistive technology. The console uses named controls and navigation landmarks, a skip link, and text labels for operational states.

## Testing and known limitations

The [console test suite](web/tests/console.spec.ts) exercises key workflows in Chromium, including keyboard access to diagnostics and chart series controls. Coverage reflects the workflows in that suite. Feedback about other browsers, screen readers, and input methods is welcome.

Telemetry charts use a canvas. Open **View interval data** on the overview or **Recent samples** on other charts for a table of values. Recent-sample tables show the latest samples from their chart.

## Report an accessibility barrier

Open a [bug report](https://github.com/stecklum/spool/issues/new?template=bug-report.yml). Describe the task, where you encountered the barrier, what you expected, and the browser, operating system, or assistive technology you were using. Screenshots are optional. A description of the affected control and how you reached it is enough to start.

When contributing to the console, check that affected controls remain reachable by keyboard, that focus is visible, and that status or error information is available as text.
