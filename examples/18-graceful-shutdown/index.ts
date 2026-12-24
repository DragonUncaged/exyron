/**
 * Example 18: Graceful Shutdown and Pausing
 *
 * Demonstrates:
 *   - Pausing one queue from another instance, while other queues keep running
 *   - Stopping on SIGTERM with a time limit
 *   - A handler that uses ctx.signal to stop when its job is taken back
 *   - A second worker picking up what the first one returned
 */
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { Exyron } from '@exyron/core'
import { sqlite } from '@exyron/backend-sqlite'

const dir = mkdtempSync(join(tmpdir(), 'exyron-example-'))
const path = join(dir, 'jobs.db')

// Two instances sharing one database, as two processes would.
async function connect(name: string): Promise<Exyron> {
  const q = new Exyron()
  q.use(sqlite({ path }))
  q.events.on('job:completed', (event) => {
    const { name: job } = event.data as { name: string }
    console.log(`  [${name}] completed ${job}`)
  })
  await q.start()
  return q
}

async function main() {
  const worker = await connect('worker')
  const admin = await connect('admin')

  worker.handle('email', async () => { await sleep(50) })
  worker.handle('report', async (ctx) => {
    // Passing the signal on ends the wait as soon as the job is taken back.
    await sleep(60_000, undefined, { signal: ctx.signal })
  })
  worker.startWorker('email', { pauseCheckInterval: 100 })

  console.log('1. Pause "email" from the other instance')
  await admin.pause('email')
  await admin.enqueue('email', { to: 'alice@example.com' })
  await sleep(300)
  console.log(`  paused: ${await worker.isPaused('email')}, nothing has run`)

  console.log('2. Resume it')
  await admin.resume('email')
  await sleep(300)

  console.log('3. SIGTERM while a one-minute report is running, with a 500ms limit')
  await admin.enqueue('report', { month: 'December' }, { timeout: 90_000 }) // the default is 30 seconds
  worker.startWorker('report')
  await sleep(200)

  const stopped = new Promise<void>((resolve) => {
    worker.stopOnSignals({
      timeout: 500,
      onStopped: (result, signal) => {
        console.log(`  stopped on ${signal}: ${result.finished} finished, ${result.returned} returned`)
        resolve() // a real service would call process.exit() here
      },
    })
  })
  process.kill(process.pid, 'SIGTERM') // what Kubernetes, Docker or systemd would send
  await stopped

  console.log('4. The other instance takes over the report')
  admin.handle('report', async (ctx) => { console.log(`  attempt ${ctx.job.attempt}`) })
  await admin.processNext('report')
  await admin.stop()
}

main()
  .finally(() => rmSync(dir, { recursive: true, force: true }))
  .catch((err) => {
    console.error(err)
    process.exitCode = 1
  })
