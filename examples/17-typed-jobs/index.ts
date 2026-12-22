/**
 * Example 17: Typed Jobs
 *
 * Demonstrates:
 *   - Defining a job once with defineJob(): name, payload schema, default options
 *   - A payload that is checked at enqueue and typed in the handler, with no cast
 *   - Schema defaults and transforms applied once, before the job is stored
 *   - PayloadValidationError: which fields failed, without the rejected values
 *   - enqueueBulk with definitions (all or nothing) and ctx.enqueue in a handler
 *
 * Any Standard Schema library works (zod, valibot, arktype, ...). This one uses zod.
 *
 * Run: npx tsx examples/17-typed-jobs/index.ts
 */

import { Exyron, PayloadValidationError, defineJob } from '@exyron/core'
import { sqlite } from '@exyron/backend-sqlite'
import { z } from 'zod'

// ── Define each job once, and share the definitions between producer and worker ──

const sendReceipt = defineJob(
  'send-receipt',
  z.object({
    to: z.string().trim().toLowerCase().email(),
    orderId: z.string(),
  }),
)

const chargeOrder = defineJob(
  'charge-order',
  z.object({
    orderId: z.string(),
    email: z.string().email(),
    amount: z.number().int().positive(),
    currency: z.enum(['usd', 'eur']).default('usd'),
  }),
  { queue: 'billing', maxRetries: 5 },
)

async function main() {
  console.log('=== Typed Jobs ===\n')

  const q = new Exyron()
  q.use(sqlite({ path: ':memory:' }))

  // ctx.job.payload is typed from the schema; currency is always set here.
  q.handle(chargeOrder, async (ctx) => {
    const { orderId, email, amount, currency } = ctx.job.payload
    console.log(`  [charge-order] ${orderId}: ${(amount / 100).toFixed(2)} ${currency.toUpperCase()}`)
    await ctx.enqueue(sendReceipt, { to: email, orderId })
    return { charged: amount }
  })

  q.handle(sendReceipt, async (ctx) => {
    console.log(`  [send-receipt] ${ctx.job.payload.orderId} to ${ctx.job.payload.to}`)
  })

  await q.start()

  console.log('-- Enqueue valid payloads --')
  await q.enqueue(chargeOrder, { orderId: 'A-1', email: 'Alice@Example.com', amount: 4999 })
  await q.enqueueBulk([
    { name: chargeOrder, payload: { orderId: 'A-2', email: 'bob@example.com', amount: 1250, currency: 'eur' } },
    { name: sendReceipt, payload: { to: ' carol@example.com ', orderId: 'A-0' } },
  ])

  console.log('\n-- Enqueue a bad payload --')
  try {
    // A wrong type, such as amount: '4999', would not compile. A bad value is caught here.
    await q.enqueue(chargeOrder, { orderId: 'A-3', email: 'not-an-email', amount: -1 })
  } catch (err) {
    if (!(err instanceof PayloadValidationError)) throw err
    console.log(`  ${err.message}`)
    console.log(`  issues: ${JSON.stringify(err.issues)}`)
  }

  console.log('\n-- Process --')
  while (await q.processNext('billing')) {}
  while (await q.processNext('send-receipt')) {}

  await q.stop()
  console.log('\nDone!')
}

main().catch(console.error)
