import { expect, test } from '@playwright/test'
import { execFile, spawn, type ChildProcess } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { createServer, type AddressInfo } from 'node:net'
import { tmpdir } from 'node:os'
import { dirname, resolve } from 'node:path'
import { promisify } from 'node:util'

const run = promisify(execFile)
const origin = 'http://127.0.0.1:3001'
const admin = origin + '/admin/api/v1'
const firstPassword = 'first browser test password'
const nextPassword = 'new browser test password'

test('set up a fresh container profile, use its starter queue and reset the admin password', async ({ browser, page, request }) => {
  const listener = createServer().listen(0, '127.0.0.1')
  await once(listener, 'listening')
  const port = (listener.address() as AddressInfo).port
  await new Promise<void>((done, fail) => listener.close(error => error ? fail(error) : done()))

  const data = await mkdtemp(resolve(tmpdir(), 'spool-local-setup-'))
  const binary = process.env.SPOOL_TEST_BINARY ?? resolve('../target/debug/spool')
  const control = process.env.SPOOL_TEST_CONTROL_BINARY ?? resolve(dirname(binary), 'spoolctl')
  const env = {
    PATH: process.env.PATH,
    SPOOL_BIND_ADDR: `127.0.0.1:${port}`,
    SPOOL_BROKER_DB: resolve(data, 'spool.db'),
    SPOOL_ADMIN_ASSETS: resolve('dist'),
  }
  const broker = `http://127.0.0.1:${port}`
  const queue = broker + '/v1/namespaces/default'
  let child: ChildProcess | undefined
  let finished: Promise<unknown> | undefined
  let output = ''
  const code = async (...args: string[]) => (await run(control, args, { env })).stdout.trim()

  async function start() {
    output = ''
    child = spawn(binary, ['--container-defaults'], { cwd: data, env, stdio: ['ignore', 'pipe', 'pipe'] })
    child.stdout?.on('data', chunk => { output += chunk })
    child.stderr?.on('data', chunk => { output += chunk })
    child.on('error', error => { output += String(error) })
    finished = new Promise(resolve => child!.once('close', resolve))
    await expect.poll(async () => {
      if (child?.exitCode !== null) throw new Error(output)
      return (await request.get(broker + '/readyz', { timeout: 500 }).catch(() => undefined))?.status()
    }, { timeout: 8_000 }).toBe(200)
  }

  async function stop() {
    child?.kill()
    await finished
  }

  const other = await browser.newContext()
  try {
    await start()
    const target = { kind: 'queue', name: 'jobs' }
    const message = { target, subject: 'jobs.test', contentType: 'text/plain', payloadBase64: 'aGVsbG8=' }
    expect((await request.post(queue + '/publish', { data: message })).status()).toBe(401)
    const retention = async (action: string, ...args: string[]) =>
      JSON.parse(await code('retention', action, '--namespace', 'default', ...args))
    const initial = await retention('status')
    expect(initial).toMatchObject({ enabled: false, retentionDays: 30 })
    await expect(retention('enable', '--days', '6')).rejects.toThrow()
    const enabled = await retention('enable', '--days', '14')
    expect(enabled).toMatchObject({ enabled: true, retentionDays: 14 })
    expect(enabled.revision).toBeGreaterThan(initial.revision)
    await expect.poll(async () => (await retention('status')).lastScanMs).not.toBeNull()
    const disabled = await retention('disable')
    expect(disabled).toMatchObject({ enabled: false, retentionDays: 14 })
    expect(disabled.revision).toBeGreaterThan(enabled.revision)
    const setup = await code('setup-code')
    expect((await request.post(admin + '/session/local/setup', {
      headers: { Origin: 'http://untrusted.test' }, data: { code: setup, password: firstPassword },
    })).status()).toBe(403)

    await page.goto(origin + '/admin/')
    await expect(page.getByRole('heading', { name: 'Set up SPOOL' })).toBeVisible()
    await page.getByLabel('One-time code').fill(setup)
    await page.getByLabel('Admin password', { exact: true }).fill(firstPassword)
    await page.getByLabel('Confirm password', { exact: true }).fill(firstPassword)
    await page.getByRole('button', { name: 'Save password' }).click()
    await expect(page.getByRole('heading', { name: 'Connect to your first queue' })).toBeVisible()
    expect((await page.request.post(admin + '/keys', {
      headers: { Origin: origin }, data: { namespace: 'default', application: 'starter' },
    })).status()).toBe(403)
    await page.route('**/admin/api/v1/keys', async route => {
      await route.fulfill({ status: 429, json: { code: 'busy', message: 'Try again shortly.' } })
    }, { times: 1 })
    await page.getByRole('button', { name: 'Create application key' }).click()
    await expect(page.getByRole('alert')).toHaveText('Try again shortly.')
    await page.getByRole('button', { name: 'Retry key issuance' }).click()
    const keyField = page.getByLabel('Application API key')
    await expect(keyField).toBeVisible()
    const credential = { Authorization: 'Bearer ' + await keyField.inputValue() }
    await expect(page.getByRole('button', { name: 'Create application key' })).toHaveCount(0)

    const policy = async (op: string, ...args: string[]) => JSON.parse(await code(
      'retry-policy', op, '--namespace', 'default', '--queue', 'jobs', ...args))
    const defaults = await policy('show')
    expect(defaults.retryScheduleMs).toEqual([1000, 2000, 4000, 8000])
    const custom = await policy('set', '--initial-delay', '1500ms', '--multiplier', '1.5',
      '--max-delay', '3s', '--max-attempts', '4', '--expected-revision', String(defaults.revision))
    expect(custom.retryScheduleMs).toEqual([1500, 2250, 3000])

    const publish = await request.post(queue + '/publish', { headers: credential, data: message })
    expect(publish.status()).toBe(201)
    await expect(policy('reset', '--expected-revision', String(defaults.revision))).rejects.toThrow()
    expect(await policy('reset', '--expected-revision', String(custom.revision))).toMatchObject({ source: 'default' })
    const receive = await request.post(queue + '/receive', { headers: credential, data: { target, limit: 1, waitMs: 0 } })
    expect(receive.status()).toBe(200)
    const [delivery] = (await receive.json()).deliveries
    expect(delivery.message.messageId).toBe((await publish.json()).messageId)
    expect((await request.post(queue + '/deliveries/' + delivery.deliveryId + '/complete', {
      headers: credential, data: { leaseToken: delivery.lease.token },
    })).status()).toBe(204)
    const history = JSON.parse(await code('message', 'history', '--namespace', 'default', '--id', delivery.message.messageId))
    expect(history.deliveries[0].retryPolicy).toEqual({ initialDelayMs: 1500, multiplier: 1.5, maxDelayMs: 3000, maxAttempts: 4 })
    expect(history.deliveries[0].attempts).toMatchObject([{ attempt: 1, transport: 'http', application: 'starter', outcome: 'completed' }])
    expect(JSON.parse(await code('delivery', 'history', '--namespace', 'default', '--id', delivery.deliveryId))).toEqual(history)
    expect(JSON.stringify(history)).not.toContain(delivery.lease.token)
    await expect(code('delivery', 'history', '--namespace', 'other', '--id', delivery.deliveryId)).rejects.toThrow()
    await page.getByRole('button', { name: 'Open queue' }).click()
    await expect(page.getByRole('link', { name: 'jobs', exact: true })).toBeVisible()
    await expect(keyField).toHaveCount(0)
    await expect(page.getByRole('button', { name: /Confirm.*password/ })).toHaveCount(0)
    await page.getByRole('link', { name: 'Access', exact: true }).click()
    await page.getByRole('button', { name: 'Issue key' }).click()
    const issue = page.getByRole('dialog', { name: 'Issue API key' })
    await issue.getByLabel('Application').fill('starter')
    await page.route('**/admin/api/v1/keys', route => route.fulfill({
      status: 403, json: { code: 'reauthentication_required' },
    }), { times: 1 })
    await issue.getByRole('button', { name: 'Issue key' }).click()
    await issue.getByRole('button', { name: 'Confirm admin password' }).click()
    await page.getByLabel('Admin password', { exact: true }).fill(firstPassword)
    await page.getByRole('button', { name: 'Confirm password', exact: true }).click()
    await expect(issue.getByRole('alert')).toHaveCount(0)
    await expect(issue.getByLabel('Application')).toHaveValue('starter')
    await issue.getByRole('button', { name: 'Cancel' }).click()

    // Close the live stream so the broker can shut down cleanly.
    await page.goto('about:blank')
    await stop()
    await start()
    await page.goto(origin + '/admin/#queues?namespace=default')
    await expect(page.getByRole('heading', { name: 'Sign in', exact: true })).toBeVisible()
    await page.getByLabel('Admin password', { exact: true }).fill(firstPassword)
    await page.getByRole('button', { name: 'Sign in', exact: true }).click()
    await expect(page.getByRole('link', { name: 'jobs', exact: true })).toBeVisible()
    expect((await request.post(admin + '/session/local/setup', {
      headers: { Origin: origin }, data: { code: setup, password: firstPassword },
    })).status()).toBe(400)

    const resetCode = await code('admin', 'reset-password')
    const resetPage = await other.newPage()
    await resetPage.goto(origin + '/admin/')
    await expect(resetPage.getByRole('heading', { name: 'Reset admin password' })).toBeVisible()
    await resetPage.getByLabel('One-time code').fill(resetCode)
    await resetPage.getByLabel('Admin password', { exact: true }).fill(nextPassword)
    await resetPage.getByLabel('Confirm password', { exact: true }).fill(nextPassword)
    await resetPage.getByRole('button', { name: 'Save password' }).click()
    await expect(resetPage.getByRole('heading', { name: 'Overview' })).toBeVisible()
    expect(await (await page.request.get(admin + '/session')).json()).toMatchObject({ signedIn: false })
    expect((await request.post(admin + '/session/local/login', {
      headers: { Origin: origin }, data: { password: firstPassword },
    })).status()).toBe(401)
    expect((await request.post(queue + '/publish', { headers: credential, data: message })).status()).toBe(201)
  } finally {
    await other.close()
    await page.goto('about:blank').catch(() => undefined)
    await stop()
    await rm(data, { force: true, recursive: true })
  }
})
