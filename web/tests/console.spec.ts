import { expect, test } from '@playwright/test'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { createServer, type AddressInfo } from 'node:net'
import { tmpdir } from 'node:os'
import { resolve } from 'node:path'

const token = '0123456789abcdef'.repeat(4)

async function port() {
  const server = createServer().listen(0, '127.0.0.1')
  await once(server, 'listening')
  const result = (server.address() as AddressInfo).port
  await new Promise<void>((complete, fail) => server.close(error => error ? fail(error) : complete()))
  return result
}

test('administer resources, inspect live deliveries and apply configuration', async ({ page, request }) => {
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
  const errors: string[] = []
  page.on('pageerror', error => errors.push(error.message))
  try {
    await expect.poll(async () => {
      if (exited) throw new Error(output)
      return (await request.get(broker + '/readyz', { timeout: 500 }).catch(() => undefined))?.status()
    }, { timeout: 8000 }).toBe(200)
    await page.goto(recovery + '/admin/')
    await page.getByLabel('Bootstrap token').fill(token)
    await page.getByRole('button', { name: 'Sign in' }).click()
    await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
    await expect(page.getByText('Broker ready', { exact: true })).toBeVisible()

    await page.getByRole('link', { name: 'Namespaces' }).click()
    await page.getByRole('button', { name: 'New namespace' }).click()
    await page.getByRole('dialog').getByLabel('Name', { exact: true }).fill('demo')
    await page.getByRole('button', { name: 'Save resource' }).click()
    await expect(page.getByRole('button', { name: 'demo', exact: true })).toBeVisible()
    await page.getByRole('link', { name: 'Queues' }).click()
    await page.getByRole('button', { name: 'New queue' }).click()
    await page.getByRole('dialog').getByLabel('Namespace', { exact: true }).fill('demo')
    await page.getByRole('dialog').getByLabel('Name', { exact: true }).fill('jobs')
    await page.getByRole('button', { name: 'Save resource' }).click()
    await expect(page.getByRole('button', { name: 'jobs', exact: true })).toBeVisible()

    const payload = JSON.stringify({ job: 'render' })
    const published = await request.post(broker + '/v1/namespaces/demo/publish', {
      headers: { Authorization: 'Bearer ' + token },
      data: { target: { kind: 'queue', name: 'jobs' }, subject: 'jobs.render', contentType: 'application/json',
        payloadBase64: Buffer.from(payload).toString('base64') },
    })
    expect(published.status()).toBe(201)
    await page.getByRole('button', { name: 'Inspect' }).click()
    await expect(page.getByRole('region', { name: 'Backlog over time' }).getByRole('img')).toBeVisible()
    const pending = page.getByRole('group', { name: 'Pending', exact: true })
    await expect(pending).toContainText('1')
    await page.getByLabel('Delivery ID', { exact: true }).fill('1')
    await page.getByRole('button', { name: 'Apply filters' }).click()
    await page.getByRole('button', { name: 'jobs.render' }).click()
    await page.getByRole('button', { name: 'Show payload' }).click()
    await expect(page.getByText(/"job": "render"/)).toBeVisible()
    await page.getByRole('button', { name: 'Close', exact: true }).click()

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

    await page.getByRole('link', { name: 'Configuration' }).click()
    await page.getByLabel('Telemetry history targets').fill('demo queue:jobs')
    await page.getByRole('button', { name: 'Validate' }).click()
    await expect(page.getByText('The configuration is valid.')).toBeVisible()
    await page.getByRole('button', { name: 'Apply changes' }).click()
    await expect(page.getByText('Revision 2 is active.')).toBeVisible()
    await page.getByRole('link', { name: 'Audit log' }).click()
    await expect(page.getByText('configuration.apply', { exact: true })).toBeVisible()
    await expect(page.getByText('message.payload', { exact: true })).toBeVisible()
    await page.getByRole('button', { name: 'Sign out' }).click()
    await expect(page.getByRole('heading', { name: 'Sign in' })).toBeVisible()
    expect(errors).toEqual([])
  } finally {
    if (!exited) child.kill('SIGTERM')
    const watchdog = setTimeout(() => { if (!exited) child.kill('SIGKILL') }, 8000)
    await completed
    clearTimeout(watchdog)
    await rm(data, { force: true, recursive: true })
  }
})
