import { expect, test, type APIRequestContext } from '@playwright/test'
import { execFile, spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { createServer, type AddressInfo } from 'node:net'
import { tmpdir } from 'node:os'
import { resolve } from 'node:path'
import { promisify } from 'node:util'

const token = '0123456789abcdef'.repeat(4)

async function port() {
  const server = createServer().listen(0, '127.0.0.1')
  await once(server, 'listening')
  const result = (server.address() as AddressInfo).port
  await new Promise<void>((complete, fail) => server.close(error => error ? fail(error) : complete()))
  return result
}

async function startConsoleBroker(request: APIRequestContext) {
  const brokerPort = await port()
  const recoveryPort = await port()
  const broker = `http://127.0.0.1:${brokerPort}`
  const recovery = `http://127.0.0.1:${recoveryPort}`
  const data = await mkdtemp(resolve(tmpdir(), 'spool-console-'))
  const binary = process.env.SPOOL_TEST_BINARY ?? resolve('../target/debug/spool')
  const child = spawn(binary, [], {
    cwd: data,
    env: {
      PATH: process.env.PATH,
      SPOOL_BIND_ADDR: `127.0.0.1:${brokerPort}`,
      SPOOL_BROKER_DB: resolve(data, 'spool.db'),
      SPOOL_API_TOKEN: token,
      SPOOL_TELEMETRY: 'off',
      SPOOL_ADMIN_ENABLED: '1',
      SPOOL_ADMIN_ASSETS: resolve('dist'),
      SPOOL_ADMIN_RECOVERY_BIND: `127.0.0.1:${recoveryPort}`,
      SPOOL_ADMIN_RECOVERY_ORIGIN: recovery,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let output = ''
  let exited = false
  child.stdout.on('data', chunk => { output += chunk })
  child.stderr.on('data', chunk => { output += chunk })
  const completed = new Promise<void>(resolve => {
    child.once('close', () => { exited = true; resolve() })
    child.once('error', error => { output += String(error) })
  })
  async function stop() {
    if (!exited) child.kill('SIGTERM')
    const watchdog = setTimeout(() => { if (!exited) child.kill('SIGKILL') }, 8000)
    await completed
    clearTimeout(watchdog)
    await rm(data, { force: true, recursive: true })
  }

  try {
    await expect.poll(async () => {
      if (exited) throw new Error(output)
      return (await request.get(broker + '/readyz', { timeout: 500 }).catch(() => undefined))?.status()
    }, { timeout: 8000 }).toBe(200)
  } catch (error) {
    await stop()
    throw error
  }
  return { broker, recovery, database: resolve(data, 'spool.db'), stop }
}

test('theme follows the system unless overridden and syncs across console tabs', async ({ page, context, request }) => {
  const { recovery, stop } = await startConsoleBroker(request)
  try {
    await page.setViewportSize({ width: 320, height: 740 })
    await page.emulateMedia({ colorScheme: 'dark' })
    await page.goto(recovery + '/admin/')
    const theme = page.getByRole('combobox', { name: 'Theme' })
    const root = page.locator('html')
    await expect(theme).toHaveValue('system')
    await expect(root).toHaveCSS('color-scheme', 'dark')
    await expect(theme).toBeInViewport()
    expect(await root.evaluate(node => node.scrollWidth)).toBe(320)

    await page.emulateMedia({ colorScheme: 'light' })
    await expect(root).toHaveCSS('color-scheme', 'light')
    const input = page.getByLabel('Bootstrap token')
    await input.fill('draft')
    await theme.selectOption('dark')
    await expect(root).toHaveCSS('color-scheme', 'dark')
    await expect(input).toHaveValue('draft')

    // The page should already be dark before the React bundle runs.
    await page.route('**/admin/assets/index-*.js', route => route.abort(), { times: 1 })
    await page.reload()
    await expect(theme).toHaveCount(0)
    await expect(root).toHaveCSS('color-scheme', 'dark')
    await page.reload()
    await expect(theme).toHaveValue('dark')
    await expect(root).toHaveCSS('color-scheme', 'dark')

    const other = await context.newPage()
    await other.goto(recovery + '/admin/')
    const otherTheme = other.getByRole('combobox', { name: 'Theme' })
    await expect(otherTheme).toHaveValue('dark')
    await otherTheme.selectOption('light')
    await expect(theme).toHaveValue('light')
    await page.emulateMedia({ colorScheme: 'dark' })
    await expect(root).toHaveCSS('color-scheme', 'light')
    await otherTheme.selectOption('system')
    await expect(theme).toHaveValue('system')
    await expect(root).toHaveCSS('color-scheme', 'dark')
  } finally { await stop() }
})

test('theme changes repaint live charts without losing the selection when storage is blocked', async ({ page, request }) => {
  const { recovery, stop } = await startConsoleBroker(request)
  try {
    await page.emulateMedia({ colorScheme: 'light' })
    await page.addInitScript(() => {
      Object.defineProperty(window, 'localStorage', { get() { throw new DOMException('Storage disabled') } })
    })
    await page.route('**/admin/api/v1/telemetry/history?**', route => {
      const asOfMs = Date.now()
      const timeMs = Math.floor(asOfMs / 30_000) * 30_000 - 30_000
      return route.fulfill({ json: { asOfMs, bucketMs: 30_000, latestSampleAtMs: timeMs, points: [{
        timeMs, firstSampleAtMs: timeMs, lastSampleAtMs: timeMs, hasGaps: false,
        values: { 'messages.created/count': 5, 'deliveries.completed/count': 2 },
      }] } })
    })
    await page.goto(recovery + '/admin/')
    const theme = page.getByRole('combobox', { name: 'Theme' })
    await theme.selectOption('dark')
    await page.getByLabel('Bootstrap token').fill(token)
    await page.getByRole('button', { name: 'Sign in' }).click()
    await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
    await expect(theme).toHaveValue('dark')
    const chart = page.getByRole('region', { name: 'Message activity' })
    const completed = chart.getByRole('button', { name: 'Deliveries completed' })
    await completed.click()
    await chart.getByText('View interval data').click()
    const published = chart.getByRole('button', { name: 'Messages published' })
    const darkColor = await published.evaluate(node => getComputedStyle(node).color)
    const barMatchesLegend = () => chart.evaluate(node => {
      const canvas = node.querySelector('canvas')!
      const pixels = canvas.getContext('2d')!.getImageData(0, 0, canvas.width, canvas.height).data
      const legend = node.querySelector('.chart-legend button[aria-pressed="true"]')!
      const [r, g, b] = getComputedStyle(legend).color.match(/\d+/g)!.map(Number)
      for (let i = 0; i < pixels.length; i += 4) {
        if (pixels[i] === r && pixels[i + 1] === g && pixels[i + 2] === b && pixels[i + 3] === 255) return true
      }
      return false
    })
    await expect.poll(barMatchesLegend).toBe(true)
    await theme.selectOption('light')
    await expect(published).not.toHaveCSS('color', darkColor)
    await expect.poll(barMatchesLegend).toBe(true)
    await expect(completed).toHaveAttribute('aria-pressed', 'false')
    await expect(chart.getByRole('table')).toBeVisible()
    await page.reload()
    await expect(theme).toHaveValue('system')
  } finally { await stop() }
})

test('administer resources, inspect live deliveries and apply configuration', async ({ page, request }) => {
  const { broker, recovery, stop } = await startConsoleBroker(request)
  const errors: string[] = []
  page.on('pageerror', error => errors.push(error.message))
  try {
    await page.goto(recovery + '/admin/')
    await page.getByLabel('Bootstrap token').fill(token)
    await page.getByRole('button', { name: 'Sign in' }).click()
    await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
    await expect(page.getByText('Broker ready', { exact: true })).toBeVisible()
    await expect(page.getByRole('heading', { name: 'Message activity' })).toBeVisible()
    await expect(page.getByRole('region', { name: 'Polling & health checks' })).toBeHidden()
    const diagnostics = page.getByText('Traffic and storage diagnostics', { exact: true })
    await diagnostics.focus()
    await page.keyboard.press('Enter')
    const polling = page.getByRole('region', { name: 'Polling & health checks' })
    await expect(polling).toBeVisible()
    const probeRate = polling.getByRole('button', { name: /^Health probes/ }).locator('strong')
    await expect.poll(async () => {
      expect((await request.get(broker + '/readyz')).status()).toBe(200)
      return Number(await probeRate.textContent({ timeout: 500 }).catch(() => 0))
    }, { timeout: 12_000 }).toBeGreaterThan(0)
    await page.getByRole('button', { name: 'Storage', exact: true }).click()
    const latency = page.getByRole('region', { name: 'API & storage latency' })
    await expect(latency).toBeVisible()
    await expect(latency.getByRole('button', { name: /^API p95/ }).locator('strong')).toHaveCount(0)
    await page.getByRole('button', { name: 'Reliability', exact: true }).click()
    await expect(page.getByRole('heading', { name: 'Request and component failures' })).toBeVisible()
    await diagnostics.focus()
    await page.keyboard.press('Enter')
    await expect(page.getByRole('heading', { name: 'Request and component failures' })).toBeHidden()

    await page.getByRole('link', { name: 'Namespaces' }).click()
    await page.getByRole('button', { name: 'New namespace' }).click()
    await page.getByRole('dialog').getByLabel('Name', { exact: true }).fill('demo')
    await page.getByRole('button', { name: 'Save resource' }).click()
    await page.getByRole('link', { name: 'demo', exact: true }).click()
    await expect(page).toHaveURL(/#queues\?namespace=demo$/)
    await page.getByRole('button', { name: 'New queue' }).click()
    await page.getByRole('dialog').getByLabel('Namespace', { exact: true }).fill('demo')
    await page.getByRole('dialog').getByLabel('Name', { exact: true }).fill('jobs')
    await page.getByRole('button', { name: 'Save resource' }).click()
    await expect(page.getByRole('link', { name: 'jobs', exact: true })).toBeVisible()

    const payload = JSON.stringify({ job: 'render' })
    const published = await request.post(broker + '/v1/namespaces/demo/publish', {
      headers: { Authorization: 'Bearer ' + token },
      data: { target: { kind: 'queue', name: 'jobs' }, subject: 'jobs.render', contentType: 'application/json',
        payloadBase64: Buffer.from(payload).toString('base64') },
    })
    expect(published.status()).toBe(201)
    await page.getByRole('link', { name: 'Overview', exact: true }).click()
    const publishedCount = page.getByRole('group', { name: 'Messages published', exact: true }).locator('strong')
    await expect(publishedCount).toHaveText('1', { timeout: 12_000 })
    const activity = page.getByRole('region', { name: 'Message activity' })
    await activity.getByText('View interval data', { exact: true }).click()
    await expect(activity.getByRole('cell', { name: '1', exact: true })).toBeVisible()
    await page.getByRole('link', { name: 'Queues', exact: true }).click()
    await page.getByRole('button', { name: 'Refresh' }).click()
    await expect(page.getByRole('row').filter({ hasText: 'jobs' }).getByRole('cell', { name: '1', exact: true })).toBeVisible()
    const inspect = page.getByRole('link', { name: 'Inspect' })
    const resourceUrl = new URL((await inspect.getAttribute('href'))!, page.url()).href
    await page.goto(resourceUrl)
    await expect(page.getByRole('heading', { name: 'jobs', exact: true })).toBeVisible()
    await expect(page.getByText('History collection is off for this resource.', { exact: false })).toBeVisible()
    const history = await page.request.get(recovery + '/admin/api/v1/telemetry/history?namespace=demo&kind=queue&name=jobs&minutes=15')
    expect(await history.json()).toMatchObject({ scope: 'demo/queue/jobs', bucketMs: 15_000 })
    const backlog = page.getByRole('region', { name: 'Backlog over time' })
    await expect(backlog.getByRole('img')).toBeVisible()
    const pendingSeries = backlog.getByRole('button', { name: /^Pending/ })
    await pendingSeries.focus()
    await page.keyboard.press('Space')
    await expect(pendingSeries).toHaveAttribute('aria-pressed', 'false')
    const pending = page.getByRole('group', { name: 'Pending', exact: true })
    await expect(pending).toContainText('1')
    await page.getByLabel('Delivery ID', { exact: true }).fill('1')
    await page.getByRole('button', { name: 'Apply filters' }).click()
    await expect(page.getByRole('list', { name: 'Applied filters' })).toContainText('Delivery ID 1')
    await page.getByRole('button', { name: 'jobs.render' }).click()
    const toggleHistory = page.getByRole('button', { name: 'History for delivery #1' })
    await toggleHistory.focus()
    await page.keyboard.press('Enter')
    const timeline = page.getByRole('region', { name: 'History of delivery #1' })
    await expect(timeline).toContainText('No delivery attempts yet.')
    await expect(timeline).toContainText('Policy at creation · 5 attempts')
    await toggleHistory.click()
    await expect(timeline).toHaveCount(0)
    await page.getByRole('button', { name: 'Show payload' }).click()
    await expect(page.getByText(/"job": "render"/)).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(page.getByRole('dialog')).toHaveCount(0)

    const authorization = { Authorization: 'Bearer ' + token }
    const control = page.getByRole('region', { name: 'Delivery control' })
    const stateUrl = recovery + '/admin/api/v1/resources/delivery-state?kind=queue&namespace=demo&name=jobs'
    const missingCsrf = await page.request.put(stateUrl, {
      headers: { Origin: recovery }, data: { paused: true },
    })
    expect(missingCsrf.status()).toBe(403)

    await control.getByRole('button', { name: 'Pause delivery' }).click()
    await page.getByRole('dialog', { name: 'Pause delivery' }).getByRole('button', { name: 'Pause delivery' }).click()
    await expect(control.getByText('Paused', { exact: true })).toBeVisible()
    await expect(page.getByRole('group', { name: 'Ready now' })).toContainText('0')
    await expect(page.getByLabel('Delivery lifecycle totals').getByText('Ready after resume', { exact: true }).locator('..')).toContainText('1')
    const pausedRead = await request.post(broker + '/v1/namespaces/demo/receive', {
      headers: authorization, data: { target: { kind: 'queue', name: 'jobs' }, limit: 1, waitMs: 0 },
    })
    expect(await pausedRead.json()).toEqual({ deliveries: [] })
    expect((await request.get(broker + '/readyz')).status()).toBe(200)
    await page.getByRole('link', { name: 'Queues', exact: true }).last().click()
    await expect(page.getByRole('row').filter({ hasText: 'jobs' }).getByText('Paused', { exact: true })).toBeVisible()
    await page.getByRole('link', { name: 'Inspect' }).click()

    await control.getByRole('button', { name: 'Resume delivery' }).click()
    await page.getByRole('dialog', { name: 'Resume delivery' }).getByRole('button', { name: 'Resume delivery' }).click()
    await expect(control.getByText('Active', { exact: true })).toBeVisible()
    await pendingSeries.focus()
    await page.keyboard.press('Space')
    await expect(pendingSeries).toHaveAttribute('aria-pressed', 'false')
    const received = await request.post(broker + '/v1/namespaces/demo/receive', {
      headers: authorization, data: { target: { kind: 'queue', name: 'jobs' }, limit: 1, waitMs: 0 },
    })
    expect(received.status()).toBe(200)
    const [delivery] = (await received.json()).deliveries
    expect(delivery.attemptCount).toBe(1)
    await page.getByRole('button', { name: 'jobs.render' }).click()
    await toggleHistory.click()
    await expect(timeline).toContainText('Lease granted')
    const completed = await request.post(broker + '/v1/namespaces/demo/deliveries/' + delivery.deliveryId + '/complete', {
      headers: authorization, data: { leaseToken: delivery.lease.token },
    })
    expect(completed.status()).toBe(204)
    await expect(timeline).toContainText('Completed', { timeout: 10_000 })
    await expect(timeline).toContainText('HTTP')
    await expect(page.getByRole('dialog').getByText('completed', { exact: true })).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(pending).toContainText('0', { timeout: 12_000 })
    await expect(pendingSeries).toHaveAttribute('aria-pressed', 'false')
    await page.getByRole('link', { name: 'Configuration' }).click()
    const historyTargets = page.getByLabel('Telemetry history targets')
    const apply = page.getByRole('button', { name: 'Apply changes' })
    await expect(apply).toBeDisabled()
    await historyTargets.fill('demo jobz:jobs')
    await expect(page.getByText(/Line 1 needs a namespace and a valid target/)).toBeVisible()
    await expect(apply).toBeDisabled()
    await historyTargets.fill('demo queue:missing')
    await page.getByRole('button', { name: 'Validate' }).click()
    await expect(page.getByText('Telemetry history references a missing queue or subscription.')).toBeVisible()
    await page.getByRole('button', { name: 'Reload saved' }).click()
    const discard = page.getByRole('dialog', { name: 'Discard the draft?' })
    await expect(discard).toBeVisible()
    await discard.getByRole('button', { name: 'Cancel' }).click()
    await expect(historyTargets).toHaveValue('demo queue:missing')
    await historyTargets.fill('demo queue:jobs')
    await page.getByRole('button', { name: 'Validate' }).click()
    await expect(page.getByText('The configuration is valid.')).toBeVisible()
    await apply.click()
    await expect(page.getByRole('dialog', { name: 'Apply configuration changes?' })).toBeVisible()
    await page.getByRole('button', { name: 'Apply revision' }).click()
    await expect(page.getByText('Revision 2 is active.')).toBeVisible()
    await page.getByRole('link', { name: 'Audit log' }).click()
    await expect(page.getByText('configuration.apply', { exact: true })).toBeVisible()
    await expect(page.getByText('delivery.pause', { exact: true })).toHaveCount(1)
    await expect(page.getByText('delivery.resume', { exact: true })).toHaveCount(1)
    await expect(page.getByText('message.payload', { exact: true })).toBeVisible()
    await page.getByLabel('Action', { exact: true }).fill('message.payload')
    await page.getByRole('button', { name: 'Apply filters' }).click()
    await expect(page.getByRole('cell', { name: 'message.payload', exact: true })).toBeVisible()
    await expect(page.getByRole('cell', { name: 'configuration.apply', exact: true })).toHaveCount(0)

    await page.getByRole('link', { name: 'Retention' }).click()
    const retention = page.getByRole('article', { name: 'demo' })
    await expect(retention.getByText('Off', { exact: true })).toBeVisible()
    await retention.getByRole('button', { name: 'Configure' }).click()
    const editor = page.getByRole('dialog')
    await editor.getByRole('combobox').selectOption('enabled')
    const days = editor.getByRole('spinbutton')
    const saveRetention = editor.getByRole('button', { name: 'Save retention' })
    await days.fill('6')
    await expect(saveRetention).toBeDisabled()
    await days.fill('30')
    await expect(saveRetention).toBeDisabled()
    await editor.getByRole('checkbox').check()
    await saveRetention.click()
    await expect(retention.getByText('30 days')).toBeVisible()
    await retention.getByRole('button', { name: 'Configure' }).click()
    await days.fill('7')
    await expect(saveRetention).toBeDisabled()
    await editor.getByRole('combobox').selectOption('off')
    await saveRetention.click()
    await expect(retention.getByText('Off', { exact: true })).toBeVisible()
    await page.getByLabel('Namespace', { exact: true }).fill('demo')
    await page.getByLabel('Completed before (local time)').fill('2020-01-01T10:00')
    await page.getByRole('button', { name: 'Preview', exact: true }).click()
    await expect(page.getByRole('heading', { name: 'Preview results' })).toBeVisible()
    await page.getByLabel('After message ID').fill('1')
    await expect(page.getByText('Inputs changed. Run a new preview to use these settings.')).toBeVisible()

    // Simulate a replaced preview. Let the real broker reject its stale token.
    await page.route('**/admin/api/v1/retention', async route => {
      const response = await route.fetch()
      await route.fulfill({ response, json: { ...await response.json(), previewToken: 'stale', eligibleMessages: 1 } })
    }, { times: 1 })
    await page.getByRole('button', { name: 'Preview', exact: true }).click()
    await page.getByRole('button', { name: 'Apply prune' }).click()
    const conflict = page.waitForResponse(response => response.url().endsWith('/admin/api/v1/retention'))
    await page.getByRole('button', { name: 'Delete eligible messages' }).click()
    expect((await conflict).status()).toBe(409)
    await expect(page.getByText('The deletion set changed. Run a new preview.')).toBeVisible()
    await expect(page.getByRole('button', { name: 'Apply prune' })).toHaveCount(0)

    const expires: number[] = []
    for (const suffix of ['first', 'second']) {
      const dying = await request.post(broker + '/v1/namespaces/demo/publish', {
        headers: authorization, data: { target: { kind: 'queue', name: 'jobs' }, subject: `jobs.${suffix}`,
          contentType: 'application/json', payloadBase64: Buffer.from(payload).toString('base64'), ttlMs: 1000 },
      })
      expect(dying.status()).toBe(201)
      expires.push((await dying.json()).acceptedAtUnixMs + 1000)
    }
    await expect.poll(() => Date.now()).toBeGreaterThanOrEqual(Math.max(...expires))
    const recoveryRead = await request.post(broker + '/v1/namespaces/demo/receive', {
      headers: authorization, data: { target: { kind: 'queue', name: 'jobs' }, limit: 2, waitMs: 0 },
    })
    expect(await recoveryRead.json()).toEqual({ deliveries: [] })
    await page.getByRole('link', { name: 'Dead letters', exact: true }).click()
    const selectPage = page.getByRole('checkbox', { name: 'Select dead letters on this page' })
    await selectPage.check()
    await expect(page.getByText('2 selected', { exact: true })).toBeVisible()
    await page.getByRole('button', { name: 'Redrive selected' }).click()
    await page.getByRole('button', { name: 'Redrive and keep' }).click()
    await expect(page.getByText('2 redriven.', { exact: true })).toBeVisible()
    await expect(page.getByRole('columnheader', { name: 'Dead-lettered', exact: true })).toBeVisible()
    await expect(page.getByRole('button', { name: /^Delivery #/ })).toHaveCount(2)
    await expect(page.getByRole('link', { name: 'Dead letters', exact: true })).toHaveAttribute('aria-current', 'page')
    await expect(page.getByRole('checkbox', { name: /^Select delivery / })).toHaveCount(2)
    await selectPage.check()
    await page.getByRole('button', { name: 'Redrive selected' }).click()
    await page.getByRole('button', { name: 'Redrive and remove' }).click()
    await expect(page.getByText('2 already redriven. 2 originals removed.', { exact: true })).toBeVisible()
    await expect(page.getByText('No dead letters in this scope.')).toBeVisible()
    await page.getByText('Redrive receipts (2)', { exact: true }).click()
    await expect(page.getByRole('cell', { name: 'Already redriven · Original removed' })).toHaveCount(2)

    await page.goto(new URL('#queues?namespace=demo&name=missing', resourceUrl).href)
    await expect(page.getByText('This queue no longer exists in demo.')).toBeVisible()

    await page.setViewportSize({ width: 390, height: 844 })
    await expect(page.getByRole('navigation', { name: 'Console navigation' })).toBeHidden()
    const menu = page.getByRole('button', { name: 'Open navigation' })
    await menu.click()
    await page.keyboard.press('Escape')
    await expect(menu).toBeFocused()
    await menu.click()
    await page.getByRole('link', { name: 'Configuration' }).click()
    await expect(page.getByRole('heading', { name: 'Configuration' })).toBeVisible()
    await expect(page.getByRole('navigation', { name: 'Console navigation' })).toBeHidden()
    await expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth)).toBe(390)
    await menu.click()
    await page.getByRole('button', { name: 'Sign out' }).click()
    await expect(page.getByRole('heading', { name: 'Sign in' })).toBeVisible()
    expect(errors).toEqual([])
  } finally {
    await stop()
  }
})

for (const kind of ['queue', 'subscription']) {
  test(`inspect a blocked ${kind} delivery and see it become ready when the head completes`, async ({ page, request }) => {
    const { broker, recovery, stop } = await startConsoleBroker(request)
    const target = kind === 'queue' ? { kind, name: 'jobs' } : { kind: 'topic', name: 'events' }
    const receiveTarget = kind === 'queue' ? target : { kind, topic: 'events', subscription: 'audit' }
    const route = kind === 'queue' ? 'queues?namespace=demo&name=jobs' : 'subscriptions?namespace=demo&topic=events&name=audit'
    const headers = { Authorization: 'Bearer ' + token }
    const demo = broker + '/v1/namespaces/demo'
    try {
      expect((await request.post(broker + '/v1/namespaces', { headers, data: { name: 'demo' } })).status()).toBe(201)
      expect((await request.post(demo + '/' + target.kind + 's', { headers, data: { name: target.name } })).status()).toBe(201)
      if (kind === 'subscription') {
        expect((await request.post(demo + '/topics/events/subscriptions',
          { headers, data: { name: 'audit', filters: ['job.*'] } })).status()).toBe(201)
      }
      for (const subject of ['job.first', 'job.blocked']) {
        const publish = await request.post(demo + '/publish', { headers, data: {
          target, subject, orderingKey: 'order:42', contentType: 'text/plain', payloadBase64: 'aGVsbG8=',
        } })
        expect(publish.status(), await publish.text()).toBe(201)
      }

      const login = await page.request.post(recovery + '/admin/api/v1/session/bootstrap',
        { headers: { Origin: recovery }, data: { token } })
      expect(login.status()).toBe(204)
      await page.goto(recovery + '/admin/#' + route)
      const blocked = page.getByLabel('Delivery lifecycle totals').locator('div').filter({ hasText: /^Blocked by ordering key/ })
      await expect(blocked.locator('dd')).toHaveText('1', { timeout: 12_000 })
      await page.getByRole('button', { name: 'View blocked' }).click()
      const rows = page.getByRole('region', { name: 'Deliveries', exact: true })
      await expect(rows.getByRole('combobox', { name: 'State', exact: true })).toHaveValue('ordering_blocked')
      await expect(rows.getByRole('button', { name: /^job\./ })).toHaveText(['job.blocked'])
      await expect(rows.locator('.state.ordering_blocked')).toHaveText('Blocked by ordering key')
      await rows.getByRole('button', { name: 'job.blocked' }).click()
      const detail = page.getByRole('dialog')
      await expect(detail).toContainText('order:42')
      await expect(detail).toContainText('Waiting for an earlier delivery with the same key.')
      await expect(detail).not.toContainText('Available since')
      await page.keyboard.press('Escape')

      const receive = await request.post(demo + '/receive', { headers, data: { target: receiveTarget, limit: 2 } })
      const { deliveries } = await receive.json()
      expect(deliveries).toHaveLength(1)
      const [lease] = deliveries
      expect((await request.post(demo + '/deliveries/' + lease.deliveryId + '/complete',
        { headers, data: { leaseToken: lease.lease.token } })).status()).toBe(204)
      await rows.getByRole('button', { name: 'Refresh' }).click()
      await expect(rows.getByText('No entries match the applied filters.')).toBeVisible()
      await rows.getByRole('button', { name: 'Clear filters' }).click()
      await expect(rows.getByRole('row').filter({ hasText: 'job.blocked' }).locator('.state.ready')).toBeVisible()
      await expect(blocked.locator('dd')).toHaveText('0', { timeout: 12_000 })
    } finally {
      await stop()
    }
  })
}

test('discover scheduled deliveries and distinguish retry, readiness and missing statistics', async ({ page, request }) => {
  test.setTimeout(55_000)
  const { broker, recovery, database, stop } = await startConsoleBroker(request)
  const run = promisify(execFile)
  const admin = recovery + '/admin/api/v1'
  const queuePath = recovery + '/admin/#queues?namespace=demo&name=jobs'
  const target = { kind: 'queue', name: 'jobs' }
  const headers = { Authorization: 'Bearer ' + token }
  const demo = '/v1/namespaces/demo'
  async function create(path: string, data: object) {
    const response = await request.post(broker + path, { headers, data })
    expect(response.status(), await response.text()).toBe(201)
    return response.json()
  }
  function publish(subject: string, scheduledAtUnixMs?: number, destination = target) {
    return create(demo + '/publish', { target: destination, subject, contentType: 'text/plain',
      payloadBase64: 'aGVsbG8=', scheduledAtUnixMs, ttlMs: 120_000 })
  }
  try {
    await create('/v1/namespaces', { name: 'demo' })
    await create(demo + '/queues', { name: 'jobs' })
    await create(demo + '/topics', { name: 'events' })
    await create(demo + '/topics/events/subscriptions', { name: 'audit', filters: ['job.*'] })

    const login = await page.request.post(admin + '/session/bootstrap', { headers: { Origin: recovery }, data: { token } })
    expect(login.status()).toBe(204)
    await page.goto(queuePath)
    const totals = page.getByLabel('Delivery lifecycle totals')
    await expect(totals.getByText('No scheduled deliveries')).toBeVisible()

    await publish('job.retry')
    const response = await request.post(broker + demo + '/receive', { headers, data: { target, limit: 1 } })
    const [lease] = (await response.json()).deliveries
    expect((await request.post(broker + demo + '/deliveries/' + lease.deliveryId + '/abandon',
      { headers, data: { leaseToken: lease.lease.token } })).status()).toBe(204)
    await run('sqlite3', [database, '.timeout 3000',
      `UPDATE deliveries SET available_at_unix_ms=${Date.now() + 60_000} WHERE id=${Number(lease.deliveryId)};`])

    const future = Date.now() + 60_000
    const late = await publish('job.late', future + 5_000)
    const first = await publish('job.first', future)
    const second = await publish('job.second', future)
    await publish('job.topic', future, { kind: 'topic', name: 'events' })

    await expect(totals.locator('div').filter({ hasText: /^Scheduled\s*3$/ })).toBeVisible({ timeout: 12_000 })
    await expect(totals.locator('div').filter({ hasText: /^Delayed retry\s*1$/ })).toBeVisible()
    await expect(totals.locator('div').filter({ hasText: /^Next scheduled/ }).locator('time'))
      .toHaveAttribute('datetime', new Date(future).toISOString())
    const scheduled = page.getByRole('button', { name: 'View scheduled' })
    await scheduled.focus()
    await page.keyboard.press('Enter')
    await expect(page.getByRole('heading', { name: 'Deliveries' })).toBeFocused()
    const rows = page.getByRole('region', { name: 'Deliveries', exact: true })
    await expect(rows.getByRole('button', { name: /^job\./ })).toHaveText(['job.first', 'job.second', 'job.late'])
    await page.getByRole('button', { name: 'job.first' }).click()
    const detail = page.getByRole('dialog')
    await expect(detail.locator('dt').filter({ hasText: /^Original schedule$/ })).toBeVisible()
    const expiry = 'time[datetime="' + new Date(future + 120_000).toISOString() + '"]'
    await expect(detail.getByRole('region', { name: 'Delivery history' }).locator(expiry)).toBeVisible()
    await page.keyboard.press('Escape')

    const paging = admin + '/messages?namespace=demo&kind=queue&name=jobs&state=scheduled&limit=1'
    let cursor = ''
    for (const id of [first.messageId, second.messageId, late.messageId]) {
      const result = await page.request.get(paging + (cursor ? '&before=' + encodeURIComponent(cursor) : ''))
      expect(result.status()).toBe(200)
      const data = await result.json()
      expect(data.items.map((item: { messageId: string }) => item.messageId)).toEqual([id])
      cursor = data.nextBefore
    }
    expect(cursor).toBeNull()

    await page.goto(recovery + '/admin/#topics?namespace=demo&name=events')
    const topic = page.getByRole('row').filter({ hasText: 'job.topic' })
    await expect(topic.getByText('Published', { exact: false })).toBeVisible()
    await expect(topic.locator('time')).toHaveAttribute('datetime', new Date(future).toISOString())
    await page.goto(recovery + '/admin/#subscriptions?namespace=demo&topic=events&name=audit')
    const subscriptionRow = page.getByRole('row').filter({ hasText: 'job.topic' })
    await expect(subscriptionRow.getByText('Scheduled', { exact: false }).first()).toBeVisible()
    await page.getByRole('button', { name: 'Edit retry policy' }).click()
    const editor = page.getByRole('dialog')
    await editor.getByLabel('Initial delay', { exact: true }).fill('1.001')
    await editor.getByLabel('Multiplier').fill('1.5')
    await editor.getByLabel('Attempts including first').fill('10')
    await expect(editor.getByRole('listitem').nth(1)).toContainText(/1\D?502 ms/)
    await editor.getByText('Save retry policy').click()
    await expect(page.getByRole('region', { name: 'Retry policy' })).toContainText('Custom · 10 attempts')
    await page.reload()
    await expect(page.getByRole('region', { name: 'Retry policy' })).toContainText('Custom · 10 attempts')
    await expect(subscriptionRow.getByText('0 / 5', { exact: true })).toBeVisible()
    await subscriptionRow.getByRole('button', { name: 'job.topic' }).click()
    await page.getByRole('button', { name: /History for delivery/ }).click()
    await expect(page.getByRole('region', { name: /History of delivery/ })).toContainText('Policy at creation · 5 attempts')
    await page.keyboard.press('Escape')

    await page.setViewportSize({ width: 390, height: 844 })
    await expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth)).toBe(390)
    await page.goto(queuePath)
    await publish('job.upcoming', Date.now() + 5_000)
    const upcoming = page.getByRole('row').filter({ hasText: 'job.upcoming' })
    await rows.getByRole('button', { name: 'Refresh' }).click()
    await expect(upcoming.getByText('Scheduled', { exact: false }).first()).toBeVisible()
    await expect(upcoming.locator('.state.ready')).toBeVisible({ timeout: 16_000 })

    await page.route('**/admin/api/v1/telemetry/live?**', route => route.abort())
    await page.reload()
    await expect(page.getByText('Reconnecting', { exact: true })).toBeVisible()
    await expect(totals.locator('div').filter({ hasText: /^Next scheduled/ })).toHaveText('Next scheduledUnavailable')
  } finally {
    await page.goto('about:blank').catch(() => undefined)
    await stop()
  }
})

for (const mode of ['step-up', 'session'] as const) test(`target console navigation and security controls follow the session scope (${mode})`, async ({ page, context }) => {
  const console = 'https://spool-ops.example.net'
  let brokerRole: 'admin' | null = null
  let freshSignIn = false
  let requestedRoles = false
  let appliedCsrf: string | undefined

  await context.route(console + '/admin/**', async route => {
    const { pathname } = new URL(route.request().url())
    const api = '/admin/api/v1'
    if (pathname === api + '/session') {
      return route.fulfill({ json: {
        signedIn: true, actor: 'operator', csrf: freshSignIn ? 'renewed-csrf' : 'test-csrf', role: 'admin',
        brokerRole, namespaceRoles: { demo: 'admin', readonly: 'viewer' },
        managedPolicy: true, canIssueKeys: !brokerRole, keyTtlSeconds: 86400,
      } })
    }
    if (pathname === api + '/session/reauthenticate') {
      freshSignIn = true
      return route.fulfill({ status: 200, body: 'Identity provider fixture' })
    }
    if (pathname === api + '/configuration') {
      if (route.request().method() === 'PUT') {
        if (mode === 'step-up' && !freshSignIn) return route.fulfill({ status: 403, json: {
          code: 'reauthentication_required', message: 'Sign in again before making this change.',
        } })
        appliedCsrf = route.request().headers()['x-csrf-token']
        return route.fulfill({ json: { revision: 2, document: route.request().postDataJSON().document } })
      }
      return route.fulfill({ json: {
        configuration: { revision: 1, document: {
          authorizationToml: '', oauth2Toml: '', monitoringToml: '', webhook: null, historyTargets: [],
        } },
        deployment: { amqpEnabled: false }, limits: {},
      } })
    }
    if (pathname === api + '/roles') {
      requestedRoles = true
      const items = [{ issuer: 'https://id.example.net/', subject: 'operator', role: 'operator', namespace: 'demo' }]
      return route.fulfill({ json: { items, issuer: items[0].issuer } })
    }
    if (pathname === api + '/statistics') {
      return route.fulfill({ json: { status: 'stale', sampledAtUnixMs: 1795942800000, targets: [{ namespace: 'demo', target: 'queue:jobs' }] } })
    }
    if (pathname === api + '/resources') {
      const kind = new URL(route.request().url()).searchParams.get('kind')
      return route.fulfill({ json: { items: ['demo', 'readonly'].map(namespace => ({
        kind, namespace, name: kind === 'namespace' ? namespace : namespace + '-jobs', filters: [],
      })) } })
    }
    if (pathname.startsWith(api + '/')) {
      return route.fulfill({ json: { items: [] } })
    }
    const asset = pathname === '/admin/' ? 'index.html' : pathname.slice('/admin/'.length)
    await route.fulfill({ path: resolve('dist', asset) })
  })

  await page.goto(console + '/admin/')
  await expect(page.getByRole('heading', { name: 'Namespaces', exact: true })).toBeVisible()
  await expect(page.getByRole('link', { name: 'Overview', exact: true })).toHaveCount(0)
  await expect(page.getByRole('link', { name: 'Diagnostics', exact: true })).toHaveCount(0)

  await expect(page.getByRole('button', { name: 'New namespace' })).toHaveCount(0)
  await page.getByRole('link', { name: 'Queues', exact: true }).click()
  await expect(page.getByRole('row').filter({ hasText: 'demo-jobs' }).getByRole('button', { name: 'Delete' })).toBeVisible()
  await expect(page.getByRole('row').filter({ hasText: 'readonly-jobs' }).getByRole('button', { name: 'Delete' })).toHaveCount(0)
  await page.getByRole('link', { name: 'Access', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'Application API keys' })).toBeVisible()
  await expect(page.getByRole('heading', { name: 'Console roles' })).toHaveCount(0)
  const keyNamespace = page.getByRole('combobox', { name: 'Namespace' })
  await keyNamespace.selectOption('demo')
  await expect(keyNamespace.getByRole('option', { name: 'readonly' })).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Issue key' })).toBeEnabled()
  await page.getByRole('button', { name: 'Issue key' }).click()
  await expect(page.getByText('The key expires 1 day after issuance.')).toBeVisible()
  await page.getByRole('button', { name: 'Cancel' }).click()
  expect(requestedRoles).toBe(false)

  brokerRole = 'admin'
  await page.goto(console + '/admin/#configuration')
  await page.reload()
  await expect(page.getByRole('heading', { name: 'Configuration', exact: true })).toBeVisible()
  await expect(page.getByRole('textbox', { name: 'Statistics monitoring' })).toBeVisible()
  await expect(page.getByText(/Last successful sample .*1 sampled targets/)).toBeVisible()
  await expect(page.getByRole('textbox', { name: 'Application authorization' })).toHaveCount(0)
  await expect(page.getByText('Disabled', { exact: true })).toBeVisible()
  await expect(page.getByRole('link', { name: /Sign in again/ })).toHaveCount(0)
  const draft = 'targets = []'
  await page.getByLabel('Statistics monitoring').fill(draft)
  await page.getByRole('button', { name: 'Apply changes' }).click()
  const confirmation = page.getByRole('dialog')
  await confirmation.getByRole('button', { name: 'Apply revision' }).click()
  if (mode === 'step-up') {
    await expect(confirmation.getByRole('alert')).toHaveText('Sign in again before making this change.')
    const newTab = context.waitForEvent('page')
    await confirmation.getByRole('link', { name: /Sign in again for security changes/ }).click()
    const result = await newTab
    await expect(result).toHaveURL(/session\/reauthenticate$/)
    await result.goto(console + '/admin/?auth=renewed')
    await expect(result.getByRole('heading', { name: 'Security confirmation complete' })).toBeVisible()
    expect(freshSignIn).toBe(true)
    await result.close()
    await expect(page).toHaveURL(/#configuration$/)
    await expect(page.getByLabel('Statistics monitoring')).toHaveValue(draft)
    await expect(confirmation.getByRole('link')).toHaveCount(0)
    await expect(confirmation.getByRole('alert')).toHaveCount(0)
    expect(appliedCsrf).toBeUndefined()
    await confirmation.getByRole('button', { name: 'Apply revision' }).click()
  } else {
    await expect(confirmation).toBeHidden()
    expect(context.pages()).toHaveLength(1)
    expect(freshSignIn).toBe(false)
  }
  await expect(page.getByRole('status').filter({ hasText: 'Revision 2 is active.' })).toBeVisible()
  expect(appliedCsrf).toBe(mode === 'step-up' ? 'renewed-csrf' : 'test-csrf')

  await page.getByRole('link', { name: 'Access', exact: true }).click()
  await expect(page.getByRole('cell', { name: 'demo' })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Assign role' })).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Issue key' })).toHaveCount(0)
  await page.setViewportSize({ width: 320, height: 800 })
  await page.getByRole('button', { name: 'Open navigation' }).click()
  await page.getByRole('link', { name: 'Access', exact: true }).press('Enter')
  await expect(page.getByRole('button', { name: 'Open navigation' })).toBeFocused()

  await page.goto(console + '/admin/?auth=assurance')
  await expect(page.getByText(/check the MFA policy/)).toBeVisible()
  await page.goto(console + '/admin/?auth=failed')
  await expect(page.getByRole('heading', { name: 'Sign-in could not be completed' })).toBeVisible()
  await expect(page.getByRole('link', { name: 'Open console' })).toHaveAttribute('href', '/admin/')
})

test('operational signals link to the matching diagnostics window', async ({ page, request }) => {
  const { broker, recovery, database, stop } = await startConsoleBroker(request)
  const admin = recovery + '/admin/api/v1'
  const headers = { Authorization: 'Bearer ' + token }
  const route = '/v1/namespaces/ops'
  const target = { kind: 'queue', name: 'jobs' }
  const publish = { target, subject: 'ops.check', contentType: 'text/plain', payloadBase64: 'aGVsbG8=' }
  const signals = page.getByRole('region', { name: 'Operational signals' })
  try {
    expect((await request.post(broker + '/v1/namespaces', { headers, data: { name: 'ops' } })).status()).toBe(201)
    expect((await request.post(broker + route + '/queues', { headers, data: { name: 'jobs' } })).status()).toBe(201)
    expect((await page.request.post(admin + '/session/bootstrap', { headers: { Origin: recovery }, data: { token } })).status()).toBe(204)
    await page.goto(recovery + '/admin/#overview')
    await expect(signals.getByText('Disabled')).toBeVisible()
    await expect(signals.getByText('Latest sample', { exact: false })).toBeVisible({ timeout: 12_000 })

    const receive = (authorization = headers) => request.post(broker + route + '/receive',
      { headers: authorization, data: { target, limit: 1 } })
    const empty = await receive()
    expect(await empty.json()).toMatchObject({ deliveries: [] })
    expect((await receive({ Authorization: 'Bearer invalid' })).status()).toBe(401)
    expect((await request.post(broker + route + '/publish', { headers, data: publish })).status()).toBe(201)
    const delivered = await receive()
    expect((await delivered.json()).deliveries).toHaveLength(1)

    const triggeredAt = Date.now()
    const traceId = '1234567890abcdef0000000000000001'
    const run = promisify(execFile)
    await run('sqlite3', [database, '.timeout 3000',
      "CREATE TRIGGER test_publish_failure BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;"])
    const failed = await request.post(broker + route + '/publish', {
      headers: { ...headers, traceparent: `00-${traceId}-1234567890abcdef-01` }, data: publish,
    })
    expect(failed.status()).toBe(500)
    await expect(signals.locator('dl div').filter({ hasText: /^5xx/ }).locator('dd')).toHaveText(/^0\.[0-9]+\/s$/,
      { timeout: 12_000 })
    await expect(signals.locator('dl div').filter({ hasText: /^Receive with work/ }).locator('dd')).toHaveText(/^0\.[0-9]+\/s$/)
    await expect(signals.locator('dl div').filter({ hasText: /^Receive empty/ }).locator('dd')).toHaveText(/^0\.[0-9]+\/s$/)
    await expect(signals.locator('dl div').filter({ hasText: /^Receive failed/ }).locator('dd')).toHaveText(/^0\.[0-9]+\/s$/)
    await expect(signals.locator('dl div').filter({ hasText: /^Command failures/ }).locator('dd')).toHaveText(/^0\.[0-9]+\/s$/)

    await page.getByLabel('Chart time range').selectOption('60')
    const sent = page.waitForRequest(request => request.url().includes('/telemetry/diagnostics?'))
    await signals.getByRole('link', { name: 'View Storage diagnostics' }).click()
    const params = new URL((await sent).url()).searchParams
    expect(params.get('component')).toBe('storage')
    expect(Number(params.get('toMs')) - Number(params.get('fromMs'))).toBe(60 * 60_000)
    expect(Number(params.get('toMs'))).toBeGreaterThanOrEqual(triggeredAt)
    await expect(page.getByLabel('Component')).toHaveValue('storage')
    await expect(page.getByRole('row').filter({ hasText: 'sqlite' })).toHaveCount(1, { timeout: 15_000 })

    const row = page.getByRole('row').filter({ hasText: 'sqlite' })
    const traceRequest = page.waitForRequest(request => new URL(request.url()).searchParams.get('traceId') === traceId)
    await row.getByRole('button', { name: traceId }).click()
    const traceParams = new URL((await traceRequest).url()).searchParams
    expect(traceParams.has('fromMs')).toBe(false)
    expect(traceParams.has('toMs')).toBe(false)
    await expect(page.getByRole('button', { name: 'Trace spans' })).toHaveAttribute('aria-pressed', 'true')
    await expect(page.getByLabel('Trace ID')).toHaveValue(traceId)
    await expect(page.getByLabel('Component')).toHaveValue('')
    await expect(page.getByRole('button', { name: 'spool.broker.storage.command' })).toBeVisible({ timeout: 12_000 })
    await page.getByLabel('From (UTC)').fill('2000-01-01T00:00')
    await page.getByLabel('To (UTC)').fill('2000-01-02T00:00')
    await page.getByRole('button', { name: 'Apply time range' }).click()
    await expect(page.getByText('No diagnostic events match this view.')).toBeVisible()
    await page.route('**/telemetry/diagnostics?**', route => route.fulfill({ json: {
      items: [], capture: { status: 'stale', lastPersistedAtMs: triggeredAt, droppedEvents: 2 },
    } }))
    await page.getByRole('button', { name: 'Refresh' }).click()
    await expect(page.getByRole('status')).toContainText('Diagnostics capture is behind.')
    await expect(page.getByRole('status')).toContainText('2 events dropped')
    await page.setViewportSize({ width: 390, height: 844 })
    await expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth)).toBe(390)

    const invalid = await page.request.get(admin + '/telemetry/diagnostics?kind=log&component=storage&fromMs=2&toMs=1')
    expect(invalid.status()).toBe(400)
  } finally {
    await page.goto('about:blank').catch(() => undefined)
    await stop()
  }
})

test('resource mutations exclude display fields and write dialogs keep their response', async ({ page, request }) => {
  const { broker, recovery, stop } = await startConsoleBroker(request)
  const admin = recovery + '/admin/api/v1'
  const headers = { Authorization: 'Bearer ' + token }
  const route = '/v1/namespaces/review'
  let allowResponse: (() => void) | undefined
  try {
    for (const [url, data] of [
      ['/v1/namespaces', { name: 'review' }],
      [route + '/queues', { name: 'empty' }],
      [route + '/topics', { name: 'events' }],
      [route + '/topics/events/subscriptions', { name: 'audit', filters: ['original.*'] }],
    ] as const) {
      expect((await request.post(broker + url, { headers, data })).status()).toBe(201)
    }
    expect((await page.request.post(admin + '/session/bootstrap', { headers: { Origin: recovery }, data: { token } })).status()).toBe(204)
    await page.goto(recovery + '/admin/#queues?namespace=review')
    const queue = page.getByRole('row').filter({ hasText: 'empty' })
    await expect(queue.getByRole('cell', { name: '0', exact: true })).toHaveCount(2)
    await queue.getByRole('button', { name: 'Delete' }).click()
    await page.getByRole('dialog').getByRole('button', { name: 'Delete resource' }).click()
    await expect(queue).toHaveCount(0)

    await page.goto(recovery + '/admin/#subscriptions?namespace=review')
    const subscription = page.getByRole('row').filter({ hasText: 'original.*' })
    await subscription.getByRole('button', { name: 'Edit filters' }).click()
    const editor = page.getByRole('dialog')
    await editor.getByLabel('Subject filters, one per line').fill('changed.*')
    await editor.getByRole('button', { name: 'Save resource' }).click()
    await expect(page.getByRole('cell', { name: 'changed.*' })).toBeVisible()

    await page.goto(recovery + '/admin/#access')
    await page.getByLabel('Namespace').fill('review')
    await expect(page.getByText('No API keys to display.')).toBeVisible()
    await page.getByRole('button', { name: 'Issue key', exact: true }).click()
    const dialog = page.getByRole('dialog')
    await dialog.getByLabel('Application').fill('review-client')
    let committed!: (status: number) => void
    const receipt = new Promise<number>(resolve => { committed = resolve })
    const gate = new Promise<void>(resolve => { allowResponse = resolve })
    await page.route('**/admin/api/v1/keys', async route => {
      const response = await route.fetch()
      committed(response.status())
      await gate
      await route.fulfill({ response })
    }, { times: 1 })
    await dialog.getByRole('button', { name: 'Issue key' }).click()
    expect(await receipt).toBe(200)
    await expect(dialog.getByRole('button', { name: 'Cancel' })).toBeDisabled()
    await expect(dialog.getByRole('button', { name: 'Close' })).toBeDisabled()
    await page.keyboard.press('Escape')
    await expect(dialog).toBeVisible()
    allowResponse?.()
    await expect(dialog.getByRole('textbox', { name: /^API key/ })).toBeVisible()
    await dialog.getByRole('button', { name: 'Done' }).click()
    await page.getByRole('row').filter({ hasText: 'review-client' }).getByRole('button', { name: 'Revoke' }).click()
    await expect(dialog.getByRole('button', { name: 'Revoke', exact: true })).toBeVisible()
    await expect(dialog.getByRole('textbox', { name: /^API key/ })).toHaveCount(0)
  } finally {
    allowResponse?.()
    await page.goto('about:blank').catch(() => undefined)
    await stop()
  }
})

test('dead-letter dates and cursors order failures and the drawer honors payload encoding', async ({ page, request }) => {
  const { broker, recovery, database, stop } = await startConsoleBroker(request)
  const admin = recovery + '/admin/api/v1'
  const route = '/v1/namespaces/review'
  const headers = { Authorization: 'Bearer ' + token }
  const run = promisify(execFile)
  try {
    expect((await request.post(broker + '/v1/namespaces', { headers, data: { name: 'review' } })).status()).toBe(201)
    expect((await request.post(broker + route + '/queues', { headers, data: { name: 'jobs' } })).status()).toBe(201)
    for (const subject of ['failed.recent', 'failed.yesterday', 'failed.tied']) {
      const response = await request.post(broker + route + '/publish', { headers, data: {
        target: { kind: 'queue', name: 'jobs' }, subject,
        contentType: 'text/plain; charset=iso-8859-1', payloadBase64: Buffer.from('Jörg', 'latin1').toString('base64'),
      } })
      expect(response.status()).toBe(201)
    }
    const now = Date.now()
    await run('sqlite3', [database, '.timeout 3000',
      `UPDATE messages SET accepted_at_unix_ms=${now - 8 * 86400_000};
       UPDATE deliveries SET state='dead_lettered', attempt_count=5, dead_letter_reason='max_attempts',
          dead_lettered_at_unix_ms=CASE id WHEN 2 THEN ${now - 86400_000} ELSE ${now - 60_000} END;`])
    expect((await page.request.post(admin + '/session/bootstrap', { headers: { Origin: recovery }, data: { token } })).status()).toBe(204)
    const endpoint = admin + '/messages?namespace=review&state=dead_lettered&sort=dead_lettered&limit=1'
    let cursor = ''
    for (const id of ['3', '1', '2']) {
      const response = await page.request.get(endpoint + (cursor ? '&before=' + encodeURIComponent(cursor) : ''))
      const data = await response.json()
      expect(data.items[0].deliveryId).toBe(id)
      cursor = data.nextBefore
    }
    expect(cursor).toBeNull()

    await page.goto(recovery + '/admin/#dead-letters?namespace=review')
    const subjects = page.getByRole('button', { name: /^failed\./ })
    await expect(subjects).toHaveText(['failed.tied', 'failed.recent', 'failed.yesterday'])
    await page.getByRole('button', { name: 'Dates' }).click()
    const since = await page.evaluate(time => {
      const date = new Date(time)
      return new Date(time - date.getTimezoneOffset() * 60_000).toISOString().slice(0, 16)
    }, now - 60 * 60_000)
    await page.getByLabel('Dead-lettered after').fill(since)
    await page.getByRole('button', { name: 'Apply filters' }).click()
    await expect(subjects).toHaveText(['failed.tied', 'failed.recent'])
    await page.getByRole('button', { name: 'failed.recent' }).click()
    const dialog = page.getByRole('dialog')
    await dialog.getByRole('button', { name: 'Show payload' }).click()
    await expect(dialog.getByLabel('Payload text')).toHaveText('Jörg')
  } finally {
    await page.goto('about:blank').catch(() => undefined)
    await stop()
  }
})

test('consumer rejection appears in the dead-letter list, details and attempt history', async ({ page, request }) => {
  const { broker, recovery, stop } = await startConsoleBroker(request)
  const headers = { Authorization: 'Bearer ' + token }
  const namespaces = broker + '/v1/namespaces'
  const demo = namespaces + '/demo'
  const target = { kind: 'queue', name: 'jobs' }
  try {
    expect((await request.post(namespaces, { headers, data: { name: 'demo' } })).status()).toBe(201)
    expect((await request.post(demo + '/queues', { headers, data: { name: 'jobs' } })).status()).toBe(201)
    expect((await request.post(demo + '/publish', { headers, data: {
      target, subject: 'job.invalid', contentType: 'text/plain', payloadBase64: 'aGVsbG8=',
    } })).status()).toBe(201)
    const response = await request.post(demo + '/receive', { headers, data: { target } })
    const [lease] = (await response.json()).deliveries
    expect((await request.post(demo + '/deliveries/' + lease.deliveryId + '/dead-letter',
      { headers, data: { leaseToken: lease.lease.token } })).status()).toBe(204)

    const login = await page.request.post(recovery + '/admin/api/v1/session/bootstrap',
      { headers: { Origin: recovery }, data: { token } })
    expect(login.status()).toBe(204)
    await page.goto(recovery + '/admin/#dead-letters?namespace=demo')
    await expect(page.getByRole('cell', { name: 'Consumer rejected' })).toBeVisible()
    await page.getByRole('button', { name: 'job.invalid' }).click()
    const dialog = page.getByRole('dialog')
    await expect(dialog.getByText('Consumer rejected', { exact: true })).toBeVisible()
    await dialog.getByRole('button', { name: 'History for delivery #' + lease.deliveryId }).click()
    const history = dialog.getByRole('region', { name: 'History of delivery #' + lease.deliveryId })
    await expect(history).toContainText('Explicitly rejected by consumer')
    await expect(history).not.toContainText('Attempt limit reached')
  } finally {
    await page.goto('about:blank').catch(() => undefined)
    await stop()
  }
})

test('redrive history links to the selected subscription beyond the first 100 destinations', async ({ page, request }) => {
  const { recovery, database, stop } = await startConsoleBroker(request)
  const admin = recovery + '/admin/api/v1'
  try {
    await promisify(execFile)('sqlite3', [database, '.timeout 3000',
      `PRAGMA foreign_keys=ON;
       BEGIN IMMEDIATE;
       INSERT INTO namespaces VALUES ('demo');
       INSERT INTO topics VALUES ('demo','updates');
       WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<101)
       INSERT INTO subscriptions SELECT 'demo','updates',printf('sub%03d',i) FROM seq;
       INSERT INTO messages(namespace,target_kind,target_name,subject,content_type,payload,headers_json,accepted_at_unix_ms)
       VALUES ('demo','topic','updates','job.failed','text/plain',X'00','[]',1);
       INSERT INTO deliveries(namespace,message_id,target_kind,target_name,subscription_name,available_at_unix_ms)
       SELECT namespace,1,'topic',topic_name,name,1 FROM subscriptions ORDER BY name;
       UPDATE deliveries SET state='dead_lettered', dead_letter_reason='ttl_expired', dead_lettered_at_unix_ms=2 WHERE id=1;
       COMMIT;`])
    expect((await page.request.post(admin + '/session/bootstrap', { headers: { Origin: recovery }, data: { token } })).status()).toBe(204)
    await page.goto(recovery + '/admin/#dead-letters?namespace=demo')
    await page.getByRole('checkbox', { name: /^Select delivery / }).check()
    await page.getByRole('button', { name: 'Redrive selected' }).click()
    await page.getByRole('button', { name: 'Redrive and keep' }).click()
    await page.getByRole('button', { name: 'job.failed' }).click()
    await page.getByRole('button', { name: 'History for delivery #1', exact: true }).click()
    const original = page.getByRole('region', { name: 'History of delivery #1', exact: true })
    await original.getByRole('button', { name: /Redrive copy/ }).click()
    const copy = page.getByRole('region', { name: 'History of delivery #102' })
    await expect(copy).toContainText('updates/sub001')
    await copy.getByRole('button', { name: /Original message/ }).click()
    await expect(original).toContainText('TTL expired')
    await expect(original).toBeFocused()
    await expect(page.getByText(/Selected delivery #1 is on another page/)).toBeVisible()
  } finally {
    await page.goto('about:blank').catch(() => undefined)
    await stop()
  }
})

test('returning to Overview waits for a new sample and open charts reload peak history', async ({ page }) => {
  const console = 'https://spool-ops.example.net'
  const started = Date.now()
  let peakRequests = 0
  await page.clock.install({ time: started })
  await page.addInitScript(() => {
    const streams: EventTarget[] = []
    class ReplayStream extends EventTarget {
      constructor() { super(); streams.push(this) }
      close() {}
    }
    Object.assign(window, { EventSource: ReplayStream, replayStreams: streams })
  })
  await page.route(console + '/admin/**', async route => {
    const { pathname, searchParams } = new URL(route.request().url())
    const api = '/admin/api/v1'
    if (pathname === api + '/session') return route.fulfill({ json: {
      signedIn: true, actor: 'operator', csrf: 'test-csrf', role: 'viewer', brokerRole: 'viewer', namespaceRoles: {},
      managedPolicy: true, canIssueKeys: false,
    } })
    if (pathname === api + '/telemetry/history') {
      if (searchParams.get('aggregation') === 'peaks') {
        peakRequests += 1
        return route.fulfill({ json: { scope: 'broker', bucketMs: 10_000, aggregation: 'peaks', points: [] } })
      }
      return route.fulfill({ json: { points: [], bucketMs: 30_000 } })
    }
    if (pathname.startsWith(api + '/')) return route.fulfill({ json: { items: [] } })
    const asset = pathname === '/admin/' ? 'index.html' : pathname.slice('/admin/'.length)
    await route.fulfill({ path: resolve('dist', asset) })
  })
  await page.goto(console + '/admin/#overview')
  function sample(timeMs: number) {
    return page.evaluate(time => {
      const { replayStreams } = window as Window & { replayStreams: EventTarget[] }
      replayStreams.at(-1)?.dispatchEvent(new MessageEvent('sample', { data: JSON.stringify({
        timeMs: time, scope: 'broker', ready: true, amqpEnabled: true,
        global: { timeMs: time, values: { 'amqp.handshakes.rejected/s': 2 } },
      }) }))
    }, timeMs)
  }
  await expect(page.getByText('Connecting', { exact: true })).toBeVisible()
  await expect.poll(() => page.evaluate(() => (window as Window & { replayStreams: EventTarget[] }).replayStreams.length))
    .toBe(1)
  await sample(started)
  await expect(page.getByText('Broker ready', { exact: true })).toBeVisible()
  await expect(page.getByRole('region', { name: 'Operational signals' })
    .locator('dl div').filter({ hasText: 'Rejected handshakes' }).locator('dd')).toHaveText('2/s')

  await page.getByRole('link', { name: 'Queues', exact: true }).click()
  await page.getByRole('link', { name: 'Overview', exact: true }).click()
  await expect(page.getByText('Connecting', { exact: true })).toBeVisible()
  await expect(page.getByText('Broker ready', { exact: true })).toHaveCount(0)

  await page.getByLabel('Chart time range').selectOption('60')
  await page.getByText('Traffic and storage diagnostics', { exact: true }).click()
  await expect.poll(() => peakRequests).toBe(1)
  await page.clock.fastForward(61_000)
  await expect.poll(() => peakRequests).toBeGreaterThan(1)
})

test('retry editor previews waits, fences stale edits and restores defaults', async ({ page, request }) => {
  const { broker, recovery, stop } = await startConsoleBroker(request)
  const headers = { Authorization: 'Bearer ' + token }
  const url = recovery + '/admin/#queues?namespace=demo&name=jobs'
  try {
    expect((await request.post(broker + '/v1/namespaces', { headers, data: { name: 'demo' } })).status()).toBe(201)
    expect((await request.post(broker + '/v1/namespaces/demo/queues', { headers, data: { name: 'jobs' } })).status()).toBe(201)
    expect((await page.request.post(recovery + '/admin/api/v1/session/bootstrap',
      { headers: { Origin: recovery }, data: { token } })).status()).toBe(204)
    await page.goto(url)
    const configuration = await page.request.get(recovery + '/admin/api/v1/configuration')
    expect((await configuration.json()).limits.maxAttempts).toBe(10)
    const panel = page.getByRole('region', { name: 'Retry policy' })
    const edit = panel.getByRole('button', { name: 'Edit retry policy' })
    const form = page.getByRole('dialog')
    const retry = await page.request.get(recovery + '/admin/api/v1/resources/retry-policy?kind=queue&namespace=demo&name=jobs')
    const { defaults, limits } = await retry.json()
    await edit.click()
    await expect(form.getByLabel('Attempts including first')).toHaveValue(String(defaults.maxAttempts))
    await expect(form.getByLabel('Attempts including first')).toHaveAttribute('min', String(limits.minAttempts))
    await expect(form.getByLabel('Attempts including first')).toHaveAttribute('max', String(limits.maxAttempts))
    await expect(form.getByLabel('Multiplier')).toHaveAttribute('step', String(1 / limits.multiplierScale))
    await form.getByLabel('Initial delay', { exact: true }).fill('30')
    await expect(form.getByRole('alert')).toContainText('Maximum delay')
    await form.getByLabel('Maximum delay unit').selectOption('min')
    await form.getByLabel('Maximum delay', { exact: true }).fill('15')
    await form.getByLabel('Multiplier').fill('3')
    await form.getByLabel('Attempts including first').fill('6')
    await expect(form).toContainText('35 min total')
    const second = await page.context().newPage()
    await second.goto(url)
    await second.getByRole('button', { name: 'Edit retry policy' }).click()
    await form.getByText('Save retry policy').click()
    await expect(panel).toContainText('Custom · 6 attempts')
    await second.getByLabel('Attempts including first').fill('1')
    await expect(second.getByRole('dialog')).toContainText('first failed attempt goes to dead letters')
    await second.getByText('Save retry policy').click()
    await expect(second.getByRole('dialog').getByRole('alert')).toContainText('policy changed')
    await second.close()
    await edit.click()
    await form.getByText('Restore defaults').click()
    await form.getByText('Confirm reset').click()
    await expect(panel).toContainText(`Default · ${defaults.maxAttempts} attempts`)
  } finally {
    await page.goto('about:blank')
    await stop()
  }
})
