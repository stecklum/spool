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
    await page.getByRole('button', { name: 'Show payload' }).click()
    await expect(page.getByText(/"job": "render"/)).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(page.getByRole('dialog')).toHaveCount(0)

    const authorization = { Authorization: 'Bearer ' + token }
    const received = await request.post(broker + '/v1/namespaces/demo/receive', {
      headers: authorization, data: { target: { kind: 'queue', name: 'jobs' }, limit: 1, waitMs: 0 },
    })
    expect(received.status()).toBe(200)
    const [delivery] = (await received.json()).deliveries
    expect(delivery.attemptCount).toBe(1)
    const completed = await request.post(broker + '/v1/namespaces/demo/deliveries/' + delivery.deliveryId + '/complete', {
      headers: authorization, data: { leaseToken: delivery.lease.token },
    })
    expect(completed.status()).toBe(204)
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
    await expect(page.getByText('message.payload', { exact: true })).toBeVisible()
    await page.getByLabel('Action', { exact: true }).fill('message.payload')
    await page.getByRole('button', { name: 'Apply filters' }).click()
    await expect(page.getByRole('cell', { name: 'message.payload', exact: true })).toBeVisible()
    await expect(page.getByRole('cell', { name: 'configuration.apply', exact: true })).toHaveCount(0)

    await page.getByRole('link', { name: 'Retention' }).click()
    await page.getByLabel('Namespace', { exact: true }).fill('demo')
    await page.getByLabel('Completed before (local time)').fill('2020-01-01T10:00')
    await page.getByRole('button', { name: 'Preview', exact: true }).click()
    await expect(page.getByRole('heading', { name: 'Preview results' })).toBeVisible()
    await page.getByLabel('After message ID').fill('1')
    await expect(page.getByText('Inputs changed. Run a new preview to use these settings.')).toBeVisible()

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
    await expect(detail.locator('dt').filter({ hasText: /^Scheduled for$/ })).toBeVisible()
    await expect(detail.locator('time[datetime="' + new Date(future + 120_000).toISOString() + '"]')).toBeVisible()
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
    await expect(page.getByRole('row').filter({ hasText: 'job.topic' }).getByText('Scheduled', { exact: false }).first()).toBeVisible()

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

test('target console navigation and security controls follow the session scope', async ({ page }) => {
  const console = 'https://spool-ops.example.net'
  let brokerRole: 'admin' | null = null
  let freshSignIn = false
  let requestedRoles = false

  await page.route(console + '/admin/**', async route => {
    const { pathname } = new URL(route.request().url())
    const api = '/admin/api/v1'
    if (pathname === api + '/session') {
      return route.fulfill({ json: {
        signedIn: true, actor: 'operator', csrf: 'test-csrf', role: 'admin',
        brokerRole, namespaceRoles: { demo: 'admin', readonly: 'viewer' },
        managedPolicy: true, canIssueKeys: !brokerRole, keyTtlSeconds: 86400,
      } })
    }
    if (pathname === api + '/session/reauthenticate') {
      freshSignIn = true
      return route.fulfill({ status: 200, body: 'Sign in again' })
    }
    if (pathname === api + '/configuration') {
      return route.fulfill({ json: {
        configuration: { revision: 1, document: {
          authorizationToml: '', oauth2Toml: '', monitoringToml: '', webhook: null, historyTargets: [],
        } },
        deployment: {}, limits: {},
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
  await page.getByRole('link', { name: 'Access', exact: true }).click()
  await expect(page.getByRole('cell', { name: 'demo' })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Assign role' })).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Issue key' })).toHaveCount(0)
  await page.getByRole('link', { name: 'Sign in again for security changes' }).click()
  expect(freshSignIn).toBe(true)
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
    await row.getByRole('button', { name: traceId }).click()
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
