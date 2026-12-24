/**
 * Example 14: HTTP Workers
 *
 * Demonstrates:
 *   - Starting an HTTP worker server that external processes can poll for jobs
 *   - Bearer token authentication for the worker endpoint
 *   - Fetching and acknowledging jobs via HTTP (curl-compatible)
 *   - http:listening event when the server starts
 *
 * Run: npx tsx examples/14-http-workers/index.ts
 * Add --serve to try the printed curl commands against the queued jobs.
 */

import { Exyron } from '@exyron/core'
import { sqlite } from '@exyron/backend-sqlite'
import { httpWorkers } from '@exyron/plugin-http-workers'

const WORKER_PORT = 3100
const BEARER_TOKEN = 'worker-secret-token'

async function main() {
  console.log('=== HTTP Workers ===\n')

  const q = new Exyron()
  q.use(sqlite({ path: ':memory:' }))

  // Start an HTTP server that exposes a dequeue/ack/nack API.
  // External workers (any language) can fetch and process jobs via HTTP.
  q.use(httpWorkers({
    port: WORKER_PORT,
    auth: {
      type: 'bearer',
      tokens: [BEARER_TOKEN],   // Multiple tokens supported for key rotation
    },
    queues: ['default', 'high-priority', 'email'],  // Allowed queues
  }))

  // Also register an in-process handler as fallback.
  q.handle('process-order', async (ctx) => {
    const { orderId } = ctx.job.payload as { orderId: string }
    console.log(`  [in-process] Processing order ${orderId}`)
    return { processed: true, orderId, processor: 'in-process' }
  })

  // ── Events ─────────────────────────────────────────────────────────────────

  q.events.on('http:listening', (e) => {
    const d = e.data as { port: number }
    console.log(`  [event] http:listening  port=${d.port}`)
    console.log(`  HTTP worker server accepting connections on :${d.port}`)
  })

  q.events.on('job:enqueued', (e) => {
    const d = e.data as { jobId: string; name: string }
    console.log(`  [event] job:enqueued  id=${d.jobId.slice(0, 8)}  name=${d.name}`)
  })

  q.events.on('job:completed', (e) => {
    const d = e.data as { jobId: string; name: string; result: unknown }
    console.log(`  [event] job:completed id=${d.jobId.slice(0, 8)}  name=${d.name}`)
  })

  await q.start()

  // ── Enqueue some jobs ─────────────────────────────────────────────────────

  console.log('\n-- Enqueueing jobs --')
  await q.enqueue('process-order', { orderId: 'ORD-001', items: ['book', 'pen'] }, { queue: 'default' })
  await q.enqueue('process-order', { orderId: 'ORD-002', items: ['laptop'] }, { queue: 'default' })
  await q.enqueue('process-order', { orderId: 'ORD-003', items: ['headphones'] }, { queue: 'default' })

  // ── Show curl commands ────────────────────────────────────────────────────

  console.log('\n-- HTTP API commands (run with --serve to try them) --')
  console.log(`
  # Fetch two jobs and keep the response for the next two commands:
  jobs=$(curl -fsS \\
    -H "Authorization: Bearer ${BEARER_TOKEN}" \\
    "http://localhost:${WORKER_PORT}/jobs/fetch?queue=default&count=2")

  # Acknowledge the first job:
  curl -fsS -X POST \\
    -H "Authorization: Bearer ${BEARER_TOKEN}" \\
    -H "Content-Type: application/json" \\
    -d "$(printf '%s' "$jobs" | jq -ce '.jobs[0] | {completionToken}')" \\
    "http://localhost:${WORKER_PORT}/jobs/$(printf '%s' "$jobs" | jq -er '.jobs[0].id')/ack"

  # Requeue the second job:
  curl -fsS -X POST \\
    -H "Authorization: Bearer ${BEARER_TOKEN}" \\
    -H "Content-Type: application/json" \\
    -d "$(printf '%s' "$jobs" | jq -ce '.jobs[1] | {completionToken, requeue: true, reason: "Worker error"}')" \\
    "http://localhost:${WORKER_PORT}/jobs/$(printf '%s' "$jobs" | jq -er '.jobs[1].id')/nack"
  `)

  if (process.argv.includes('--serve')) {
    console.log('Run the commands in another terminal. Press Ctrl+C to stop.')
    return
  }

  // ── Simulate an external HTTP worker using the Node built-in fetch ────────

  console.log('-- Simulating HTTP worker via fetch() --\n')

  const baseUrl = `http://localhost:${WORKER_PORT}`
  const headers = {
    'Authorization': `Bearer ${BEARER_TOKEN}`,
    'Content-Type': 'application/json',
  }

  // Process all 3 jobs via HTTP
  for (let i = 0; i < 3; i++) {
    // Step 1: Fetch the next job
    const dequeueRes = await fetch(`${baseUrl}/jobs/fetch?queue=default&count=1`, { headers })

    if (!dequeueRes.ok) {
      console.log(`  Dequeue failed: ${dequeueRes.status} ${dequeueRes.statusText}`)
      break
    }

    const { jobs: [job] } = await dequeueRes.json() as {
      jobs: Array<{ id: string; name: string; payload: unknown; completionToken: string }>
    }
    if (!job) {
      console.log('  Queue is empty.')
      break
    }

    console.log(`  Fetched job: id=${job.id.slice(0, 8)}  name=${job.name}  payload=${JSON.stringify(job.payload)}`)

    // Step 2: "Process" the job (simulate work)
    await new Promise(r => setTimeout(r, 30))

    // Step 3: Acknowledge the job as completed
    const ackRes = await fetch(`${baseUrl}/jobs/${job.id}/ack`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ completionToken: job.completionToken }),
    })

    if (ackRes.ok) {
      console.log(`  Acked job: id=${job.id.slice(0, 8)}`)
    } else {
      console.log(`  Ack failed: ${ackRes.status}`)
    }
  }

  // ── Show what happens with an unauthorized request ────────────────────────

  console.log('\n-- Unauthorized request (missing token) --')
  const unauthorizedRes = await fetch(`${baseUrl}/jobs/fetch?queue=default&count=1`)
  console.log(`  Status: ${unauthorizedRes.status} (expected: 401)`)

  await q.stop()
  console.log('\nDone!')
}

main().catch(console.error)
