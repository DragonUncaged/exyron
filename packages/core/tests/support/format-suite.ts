import { execFile } from 'node:child_process'
import net from 'node:net'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Exyron, FORMAT_CHECK_INTERVAL, FormatGuard, createJob } from '../../src/index.js'
import type { BackendAdapter, DequeuedJob, ExyronPlugin, FormatVersion } from '../../src/index.js'
import { backendOf, gate, until } from './lifecycle-suite.js'

const CONNECT = fileURLToPath(new URL('./connect.mjs', import.meta.url))
const PROCESSES = 12

/** One empty store, and a way past the adapter to see and change everything in it. */
export interface FormatStore {
  plugin(): ExyronPlugin
  /** Not connected yet */
  adapter(opts?: { skipSchemaSetup?: boolean }): BackendAdapter
  /** What a process of its own needs for `connect.mjs` */
  process: { module: string; adapterClass: string; opts: object }
  marker(): Promise<unknown>
  setMarker(version: FormatVersion): Promise<void>
  removeMarker(): Promise<void>
  /** Ways to leave a marker that nobody can read, by name */
  spoil: Record<string, () => Promise<unknown>>
  /** The whole store: structure, content, and whatever setting is kept in it */
  dump(): Promise<unknown>
  /** Let no read of this adapter through until the returned function is called. */
  cut(adapter: BackendAdapter): Promise<() => Promise<void>>
  close(): Promise<void>
}

/** A way to a server that can be cut off and opened again. */
export async function breakableProxy(target: URL, defaultPort: number) {
  const sockets = new Set<net.Socket>()
  let open = true
  const proxy = net.createServer(client => {
    if (!open) return void client.destroy()
    const server = net.connect(Number(target.port || defaultPort), target.hostname)
    client.pipe(server).pipe(client)
    for (const socket of [client, server]) {
      sockets.add(socket)
      socket.on('error', () => {})
      socket.on('close', () => { sockets.delete(socket); client.destroy(); server.destroy() })
    }
  })
  await new Promise<void>(resolve => proxy.listen(0, '127.0.0.1', resolve))
  const url = new URL(target)
  url.hostname = '127.0.0.1'
  url.port = String((proxy.address() as net.AddressInfo).port)
  const cut = () => {
    open = false
    for (const socket of sockets) socket.destroy()
  }
  return {
    url,
    cut: async () => { cut(); return async () => { open = true } },
    close: async () => {
      cut()
      await new Promise(resolve => proxy.close(resolve))
    },
  }
}

/** The format marker: what every storage package must do with it when it connects and while it is open. */
export function describeFormat(
  name: string,
  version: FormatVersion,
  openStore: () => Promise<FormatStore>,
  opts: { skip?: boolean } = {},
): void {
  describe.skipIf(opts.skip)(`${name}: the format marker`, () => {
    const other = { major: version.major + 1, minor: 3 }
    const mismatch = expect.objectContaining({ code: 'FORMAT_MISMATCH' })
    let store: FormatStore
    let connected: BackendAdapter[]
    let queues: Exyron[]

    beforeEach(async () => {
      // An open store reads the marker again on an interval timer; the tests fire it by hand
      vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] })
      connected = []
      queues = []
      store = await openStore()
    })

    afterEach(async () => {
      await Promise.all(queues.map(q => q.stop({ timeout: 0 })))
      await Promise.all(connected.map(adapter => adapter.disconnect()))
      await store.close()
      vi.useRealTimers()
    })

    async function connect(adapterOpts?: { skipSchemaSetup?: boolean }): Promise<BackendAdapter> {
      const adapter = store.adapter(adapterOpts)
      connected.push(adapter)
      await adapter.connect()
      return adapter
    }

    /** A started queue, and what it tells about its store. */
    async function start() {
      const q = new Exyron()
      q.use(store.plugin())
      queues.push(q)
      await q.start()
      const events: Error[] = []
      q.events.on('storage:format-mismatch', event => { events.push((event.data as { error: Error }).error) })
      const fetchErrors: unknown[] = []
      q.events.on('queue:fetch-error', event => { fetchErrors.push(event.data) })
      return { q, backend: backendOf(q), events, fetchErrors }
    }

    /** Let every open store look at its marker, and wait until it has. */
    async function turn(...adapters: BackendAdapter[]): Promise<void> {
      vi.advanceTimersByTime(FORMAT_CHECK_INTERVAL)
      await until(() => adapters.every(adapter => !(adapter as any).format.rechecking), 'the marker was read again')
    }

    /** Jobs in every state that a claim can leave behind. */
    async function fill(adapter: BackendAdapter): Promise<string[]> {
      const jobs = Array.from({ length: 6 }, (_, i) => createJob('work', { i }, { priority: i % 2 }))
      await adapter.enqueueBulk(jobs)
      await adapter.scheduleAt(createJob('work', {}), new Date(Date.now() + 60_000))
      const [done, dead, retried] = await adapter.dequeue('work', 4)
      await adapter.ack(done!.id, done!.completionToken, '{"ok":true}')
      await adapter.nack(dead!.id, { deadLetter: true, reason: 'no', completionToken: dead!.completionToken })
      await adapter.nack(retried!.id, { delay: 60_000, reason: 'later', completionToken: retried!.completionToken })
      return jobs.map(job => job.id)
    }

    async function filledStore(): Promise<string[]> {
      const adapter = store.adapter()
      await adapter.connect()
      const ids = await fill(adapter)
      await adapter.disconnect()
      return ids
    }

    /** Neither the adapter nor a queue on it connects, twice over, and the store stays as it is. */
    async function expectRefused(...parts: RegExp[]): Promise<void> {
      const before = await store.dump()
      for (const adapterOpts of [{}, { skipSchemaSetup: true }]) {
        const adapter = store.adapter(adapterOpts)
        for (let i = 0; i < 2; i++) {
          const refusal = await adapter.connect().then(() => undefined, error => error)
          expect(refusal).toEqual(mismatch)
          for (const part of [...parts, new RegExp(`uses format ${version.major}\\.${version.minor}$`)]) {
            expect(refusal.message).toMatch(part)
          }
        }
        expect(await adapter.healthCheck()).toBe(false)
        await expect(adapter.enqueue(createJob('work', {}))).rejects.toThrow(/not connected/i)
      }
      const q = new Exyron()
      q.use(store.plugin())
      await expect(q.start()).rejects.toEqual(mismatch)
      expect(q.isRunning).toBe(false)
      expect(vi.getTimerCount()).toBe(0)
      expect(await store.dump()).toEqual(before)
    }

    describe('on connect', () => {
      it('is written to an empty store', async () => {
        const adapter = await connect()
        expect(await store.marker()).toEqual(version)
        await adapter.enqueue(createJob('work', {}))
        expect(await adapter.dequeue('work', 1)).toHaveLength(1)
      })

      it('is written to a store that has jobs and no marker, and the jobs stay as they are', async () => {
        const ids = await filledStore()
        const reader = await connect()
        const before = await Promise.all(ids.map(id => reader.getJob(id)))
        await reader.disconnect()
        await store.removeMarker()

        const adapter = await connect()
        expect(await store.marker()).toEqual(version)
        expect(await Promise.all(ids.map(id => adapter.getJob(id)))).toEqual(before)
        expect(await adapter.dequeue('work', 10)).toHaveLength(2)
      })

      it('is read and never written by a client that must not change the store', async () => {
        await filledStore()
        await store.removeMarker()
        const before = await store.dump()
        const adapter = await connect({ skipSchemaSetup: true })
        expect(await adapter.listQueues!()).toEqual(['work'])
        await turn(adapter)
        expect(await store.dump()).toEqual(before)
        expect(await store.marker()).toBeUndefined()
      })

      it('lets a program use a store of its major version with a higher minor one, and stays', async () => {
        await filledStore()
        const higher = { ...version, minor: version.minor + 7 }
        await store.setMarker(higher)
        const { q, backend, events } = await start()
        await turn(backend)
        await q.enqueue('work', {})
        expect(await backend.dequeue('work', 10)).toHaveLength(3)
        expect(await store.marker()).toEqual(higher)
        expect(events).toEqual([])
      })

      it.each([['a later', 1], ['an earlier', -1]])('stops a program at %s major version, and nothing is changed', async (_which, step) => {
        await filledStore()
        const found = { major: version.major + step, minor: 3 }
        await store.setMarker(found)
        await expectRefused(new RegExp(`holds format ${found.major}\\.3,`))
      })

      it('stops a program at another major version of which it knows no structure', async () => {
        await store.setMarker(other)
        await expectRefused(/holds format 2\.3,/)
      })

      it('is checked before a call made while the connection is still being made', async () => {
        await filledStore()
        await store.setMarker(other)
        const before = await store.dump()
        const q = new Exyron()
        q.use(store.plugin())
        const outcomes: Promise<unknown>[] = [q.start().then(() => 'started', error => error.code)]
        for (let i = 0; i < 20; i++) {
          await new Promise(resolve => setImmediate(resolve))
          outcomes.push(q.enqueue('work', {}).then(() => 'added', () => 'refused'))
        }
        expect(await Promise.all(outcomes)).toEqual(['FORMAT_MISMATCH', ...Array.from({ length: 20 }, () => 'refused')])
        expect(await store.dump()).toEqual(before)
      })

      it('is checked for every caller that connects at the same moment', async () => {
        await store.setMarker(other)
        const adapter = store.adapter()
        const refusals = await Promise.allSettled([adapter.connect(), adapter.connect()])
        expect(refusals).toEqual([{ status: 'rejected', reason: mismatch }, { status: 'rejected', reason: mismatch }])
      })

      it('counts as another version when it cannot be read', async () => {
        await filledStore()
        for (const spoil of Object.values(store.spoil)) {
          await spoil()
          await expectRefused(/marker that cannot be read \(.+\), and/)
          await store.removeMarker()
        }
      })

      it('lets many processes connect to an empty store at once', async () => {
        const { module, adapterClass, opts: adapterOpts } = store.process
        const args = [CONNECT, module, adapterClass, JSON.stringify(adapterOpts), String(Date.now() + 1500)]
        await Promise.all(Array.from({ length: PROCESSES }, () => promisify(execFile)(process.execPath, args)))
        expect(await store.marker()).toEqual(version)
        await fill(await connect())
      }, 30_000)

      it('goes to one of two major versions that connect to an empty store at once', async () => {
        const adapters = Array.from({ length: 8 }, (_, i) => {
          const adapter = store.adapter()
          if (i % 2 === 1) (adapter as any).format = new FormatGuard(other)
          return adapter
        })
        connected.push(...adapters)
        const outcomes = await Promise.allSettled(adapters.map(adapter => adapter.connect()))
        const { major } = await store.marker() as FormatVersion
        for (const [i, outcome] of outcomes.entries()) {
          const own = i % 2 === 1 ? other.major : version.major
          if (own === major) expect(outcome.status).toBe('fulfilled')
          else expect(outcome).toEqual({ status: 'rejected', reason: mismatch })
        }
      })
    })

    describe('while the store is open', () => {
      it('lets a held lock expire after the marker changes', async () => {
        const adapter = await connect()
        expect(await adapter.acquireLock('leader', 60_000, 'owner')).toBe(true)
        await store.setMarker(other)
        await turn(adapter)

        const before = await store.dump()
        await adapter.releaseLock('leader', 'owner')
        expect(await store.dump()).toEqual(before)
      })

      it('is read on one timer, which does not keep the process alive', async () => {
        const interval = vi.spyOn(globalThis, 'setInterval')
        const adapter = await connect()
        expect(interval.mock.calls.map(([, ms]) => ms)).toEqual([20_000])
        expect((interval.mock.results[0]!.value as NodeJS.Timeout).hasRef()).toBe(false)
        await adapter.disconnect()
        expect(vi.getTimerCount()).toBe(0)
      })

      it('stops the workers when it changes; the running jobs finish and are stored, and the rest goes back', async () => {
        const { q, backend, events, fetchErrors } = await start()
        const finish = gate()
        const started: string[] = []
        q.handle('work', async ctx => {
          started.push(ctx.job.id)
          await finish.opened
          if (started[1] === ctx.job.id) throw new Error('declined')
          return 'done'
        })
        const ids = await q.enqueueBulk(Array.from({ length: 9 }, (_, i) => ({ name: 'work', payload: i, opts: { backoffBase: 5000 } })))
        q.startWorker('work', { concurrency: 2, pollInterval: 5, blockTimeout: 1000, pauseCheckInterval: 20 })
        await until(() => started.length === 2, 'two jobs run')

        await store.setMarker(other)
        await turn(backend)
        expect(events).toEqual([mismatch])
        expect(events[0]!.message).toMatch(/holds format 2\.3, and this version of Exyron uses format 1\.0$/)
        const rest = ids.filter(id => !started.includes(id))
        await until(async () => (await Promise.all(rest.map(id => backend.getJob(id)))).every(job => job!.status === 'pending'), 'the others are back')
        for (const id of rest) expect(await backend.getJob(id)).toMatchObject({ status: 'pending', attempt: 1 })

        finish.open()
        await until(async () => (await backend.getJob(started[0]!))!.status === 'completed', 'the first job is stored')
        await until(async () => (await backend.getJob(started[1]!))!.status === 'pending', 'the second job is stored')
        expect(await backend.getJob(started[0]!)).toMatchObject({ result: 'done' })
        expect(await backend.getJob(started[1]!)).toMatchObject({ attempt: 2, error: { message: 'declined' } })

        // The process goes on, takes nothing more, and says so once
        await turn(backend)
        await new Promise(resolve => setTimeout(resolve, 1200))
        expect(started).toHaveLength(2)
        expect(events).toHaveLength(1)
        expect(fetchErrors).toEqual([])
        expect(await store.marker()).toEqual(other)
        await expect(q.processNext('work')).rejects.toEqual(mismatch)

        // Stopped and started again, it looks at the store anew
        expect(await q.stop()).toMatchObject({ stranded: 0, errors: [] })
        await expect(q.start()).rejects.toEqual(mismatch)
        await store.setMarker(version)
        await q.start()
        q.startWorker('work', { pollInterval: 5 })
        await until(() => started.length > 2, 'jobs run again')
      })

      it('is noticed by a program that only adds, which goes on without adding', async () => {
        const { q, backend, events } = await start()
        await q.enqueue('work', {})
        await store.setMarker(other)
        const before = await store.dump()
        await turn(backend)
        await turn(backend)
        expect(events).toEqual([mismatch])
        await expect(q.enqueue('work', {})).rejects.toEqual(mismatch)
        await expect(q.enqueueBulk([{ name: 'work', payload: 1 }])).rejects.toEqual(mismatch)
        expect(await store.dump()).toEqual(before)
        expect(q.isRunning).toBe(true)
        expect(await backend.healthCheck()).toBe(true)
      })

      it('once changed, leaves an open store only reads and the outcomes of its own jobs', async () => {
        const adapter = await connect()
        await fill(adapter)
        await adapter.scheduleAt(createJob('work', {}), new Date(Date.now() - 1000))
        await adapter.enqueueBulk(Array.from({ length: 5 }, (_, i) => createJob('work', i, { priority: 9 })))
        const [acked, fetched, nacked, returned, updated] = await adapter.dequeue('work', 5) as [DequeuedJob, DequeuedJob, DequeuedJob, DequeuedJob, DequeuedJob]
        await adapter.pauseQueue!('paused')
        await store.setMarker(other)
        await turn(adapter)

        const before = await store.dump()
        const dead = (await adapter.listJobs({ status: 'dead' })).data[0]!
        const refused: Array<() => Promise<unknown>> = [
          () => adapter.connect(),
          () => adapter.enqueue(createJob('work', {})),
          () => adapter.enqueueBulk([createJob('work', {})]),
          () => adapter.scheduleAt(createJob('work', {}), new Date()),
          () => adapter.dequeue('work', 1),
          ...adapter.batchDequeue ? [() => adapter.batchDequeue!('work', 1), () => adapter.blockingDequeue!('work', 1000)] : [],
          () => adapter.nack(dead.id, { fromStatuses: ['dead'] }),
          () => adapter.pauseQueue!('work'),
          () => adapter.resumeQueue!('paused'),
          () => adapter.atomic([{ type: 'ack', jobId: acked.id, completionToken: acked.completionToken }, { type: 'enqueue', job: createJob('work', {}) }]),
          () => adapter.atomic([{ type: 'nack', jobId: dead.id, opts: { fromStatuses: ['dead'] } }]),
          () => adapter.atomic([{ type: 'update', jobId: dead.id, updates: { priority: 1 } }]),
        ]
        for (const call of refused) await expect(call(), String(call)).rejects.toEqual(mismatch)
        // These are run by timers, which must not see an error: they do nothing
        expect(await adapter.pollScheduled(new Date(), 10)).toEqual([])
        expect(await adapter.acquireLock('leader', 1000, 'token')).toBe(false)
        expect(await adapter.recoverStaleJobs!('work', 0)).toEqual([])
        expect(await store.dump()).toEqual(before)

        expect(await adapter.ack(acked.id, acked.completionToken)).toEqual({ alreadyCompleted: false })
        if (adapter.ackAndFetch) {
          expect(await adapter.ackAndFetch(fetched.id, fetched.completionToken, 'work', '1')).toEqual({ ackResult: { alreadyCompleted: false }, nextJob: null })
          expect(await adapter.getJob(fetched.id)).toMatchObject({ status: 'completed', result: 1 })
        }
        expect(await adapter.atomic([{ type: 'update', jobId: nacked.id, updates: { meta: { a: 1 } }, completionToken: nacked.completionToken }])).toEqual([true])
        expect(await adapter.nack(nacked.id, { reason: 'no', completionToken: nacked.completionToken })).toBe(true)
        expect(await adapter.returnJobs!([returned])).toEqual([returned.id])
        expect(await adapter.atomic([{ type: 'nack', jobId: updated.id, opts: { deadLetter: true, completionToken: updated.completionToken } }])).toEqual([true])
      })

      it('once changed, still lets it confirm the jobs it holds', async () => {
        const adapter = await connect()
        await adapter.enqueueBulk([createJob('work', {}), createJob('work', {})])
        const held = await adapter.dequeue('work', 2)
        await store.setMarker(other)
        await turn(adapter)
        await new Promise(resolve => setTimeout(resolve, 600))
        vi.advanceTimersByTime(FORMAT_CHECK_INTERVAL)
        await new Promise(resolve => setTimeout(resolve, 100))

        await store.setMarker(version)
        const later = await connect()
        expect(await later.recoverStaleJobs!('work', 500)).toEqual([])
        expect((await later.recoverStaleJobs!('work', 0)).sort()).toEqual(held.map(job => job.id).sort())
      })

      it('counts as another version when it can no longer be read', async () => {
        const { backend, events } = await start()
        await Object.values(store.spoil)[0]!()
        await turn(backend)
        expect(events).toEqual([mismatch])
      })

      it('is read again at the next turn when the connection was lost at a check', async () => {
        const { q, backend, events } = await start()
        q.handle('work', async () => {})
        const restore = await store.cut(backend)
        await store.setMarker(other)
        vi.advanceTimersByTime(FORMAT_CHECK_INTERVAL)
        await new Promise(resolve => setTimeout(resolve, 100))
        expect(events).toEqual([])

        await store.setMarker(version)
        await restore()
        await until(async () => await backend.healthCheck(), 'the store answers again')
        await turn(backend)
        expect(events).toEqual([])
        await q.enqueue('work', {})
        expect(await q.processNext('work')).toBe(true)

        await store.setMarker(other)
        await turn(backend)
        expect(events).toEqual([mismatch])
      })

      it('is written again when it is gone', async () => {
        const { q, backend, events } = await start()
        await store.removeMarker()
        await turn(backend)
        expect(await store.marker()).toEqual(version)
        await q.enqueue('work', {})
        expect(events).toEqual([])
      })
    })
  })
}
