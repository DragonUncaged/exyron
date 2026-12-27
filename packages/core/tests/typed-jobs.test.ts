import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import { z } from 'zod'
import { sqlite } from '../../backend-sqlite/src/index.js'
import { Exyron, defineJob, ExyronError, PayloadValidationError } from '../src/index.js'
import type { BackendAdapter, Job, StandardSchemaV1 } from '../src/index.js'
import { gate } from './support/lifecycle-suite.js'

const email = defineJob(
  'email.send',
  z.object({
    to: z.string().email(),
    subject: z.string().trim().default('Hello'),
  }),
)

/** Hand-written Standard Schema: async, and its transform is visible if it runs twice. */
const validateCount = vi.fn()
const countSchema: StandardSchemaV1<{ n: number }, { n: number; runs: number }> = {
  '~standard': {
    version: 1,
    vendor: 'hand-written',
    async validate(value) {
      validateCount()
      await new Promise(resolve => setTimeout(resolve, 1))
      const input = value as { n: number; runs?: number }
      if (typeof input?.n !== 'number') {
        return { issues: [{ message: `bad value ${JSON.stringify(value)}`, path: [{ key: 'n' }] }] }
      }
      return { value: { n: input.n, runs: (input.runs ?? 0) + 1 } }
    },
  },
}
const count = defineJob('count', countSchema)

async function failure(promise: Promise<unknown>): Promise<PayloadValidationError> {
  const err = await promise.then(() => undefined, e => e)
  expect(err).toBeInstanceOf(PayloadValidationError)
  return err
}

describe('typed jobs', () => {
  let q: Exyron
  let backend: BackendAdapter

  beforeEach(async () => {
    validateCount.mockClear()
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    await q.start()
    backend = q.getExposed('backend') as unknown as BackendAdapter
  })

  afterEach(async () => {
    vi.restoreAllMocks()
    await q.stop()
  })

  const stored = async (): Promise<Job[]> => (await backend.listJobs({})).data

  describe.each(['single', 'bulk'])('%s enqueue admission', mode => {
    it('refuses a typed add between a stopped startup and the next start in the same tick', async () => {
      await q.stop()
      q = new Exyron()
      q.use(sqlite({ path: ':memory:' }))
      backend = q.getExposed('backend') as unknown as BackendAdapter
      vi.spyOn(backend, 'connect').mockRejectedValueOnce(new Error('no connection'))
      const first = q.start()
      const stopping = q.stop()
      const adding = mode === 'single'
        ? q.enqueue(count, { n: 1 })
        : q.enqueueBulk([{ name: count, payload: { n: 1 } }])
      const second = q.start()

      await Promise.all([
        expect(first).rejects.toThrow('no connection'),
        expect(adding).rejects.toMatchObject({ code: 'NOT_STARTED' }),
        stopping,
        second,
      ])
      expect(validateCount).not.toHaveBeenCalled()
      expect(await stored()).toEqual([])
    })

    it('keeps storage open for an admitted add while validation is pending', async () => {
      const validation = gate()
      const delayed = defineJob('delayed-validation', {
        '~standard': {
          version: 1,
          vendor: 'test',
          async validate() {
            await validation.opened
            return { value: { n: 1, runs: 1 } }
          },
        },
      })
      const enqueue = () => mode === 'single'
        ? q.enqueue(delayed, { n: 1 }).then(id => [id])
        : q.enqueueBulk([{ name: delayed, payload: { n: 1 } }])
      const adding = enqueue()
      const stopping = q.stop()
      const outcome = Promise.allSettled([adding, stopping])
      const stoppedEarly = await Promise.race([
        stopping.then(() => true),
        new Promise<false>(resolve => setTimeout(() => resolve(false), 25)),
      ])
      validation.open()
      const [added, stopped] = await outcome
      expect(stoppedEarly).toBe(false)
      expect(added).toMatchObject({ status: 'fulfilled', value: [expect.any(String)] })
      expect(stopped).toMatchObject({ status: 'fulfilled', value: { errors: [] } })
    })
  })

  it('drains only the enqueues admitted by the storage session being stopped', async () => {
    await q.stop()
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    backend = q.getExposed('backend') as unknown as BackendAdapter
    const connected = gate()
    const connect = backend.connect.bind(backend)
    vi.spyOn(backend, 'connect').mockImplementationOnce(async () => {
      await connected.opened
      await connect()
    })

    const starting = q.start()
    const early = q.enqueue(count, { n: 1 })
    const stopping = q.stop()
    const next = q.start()
    const late = q.enqueueBulk([{ name: count, payload: { n: 2 } }])
    connected.open()

    const [earlyId, stop, [lateId]] = await Promise.all([early, stopping, late, starting, next])
    expect(stop.errors).toEqual([])
    expect(earlyId).not.toBe(lateId)
    expect(await stored()).toMatchObject([{ id: lateId, payload: { n: 2, runs: 1 } }])
  }, 10_000)

  describe('defineJob', () => {
    it('rejects an empty name and a schema that is not a Standard Schema', () => {
      expect(() => defineJob('', z.string())).toThrow(expect.objectContaining({ code: 'INVALID_JOB_DEFINITION' }))
      expect(() => defineJob('x', { parse() {} } as any)).toThrow(
        expect.objectContaining({ code: 'INVALID_JOB_DEFINITION' }),
      )
    })

    it('accepts a callable schema', async () => {
      const callable = Object.assign(() => {}, countSchema)
      await q.enqueue(defineJob('callable', callable), { n: 1 })
      expect((await stored())[0]!.payload).toEqual({ n: 1, runs: 1 })
    })
  })

  describe('enqueue', () => {
    it('stores the schema output and hands it to the handler', async () => {
      const seen = vi.fn()
      q.handle(email, async ctx => seen(ctx.job.payload))

      const id = await q.enqueue(email, { to: 'a@example.com' })
      expect((await backend.getJob(id))!.payload).toEqual({ to: 'a@example.com', subject: 'Hello' })

      await q.processNext('email.send')
      expect(seen).toHaveBeenCalledWith({ to: 'a@example.com', subject: 'Hello' })
    })

    it.each(['processNext', 'startWorker'])('validates once, not again under %s', async mode => {
      const seen = vi.fn()
      q.handle(count, async ctx => seen(ctx.job.payload))
      await q.enqueue(count, { n: 7 })

      if (mode === 'processNext') await q.processNext('count')
      else q.startWorker('count', { pollInterval: 5 })

      await vi.waitFor(() => expect(seen).toHaveBeenCalledWith({ n: 7, runs: 1 }))
      expect(validateCount).toHaveBeenCalledTimes(1)
    })

    it('rejects a bad payload before middleware runs or anything is stored', async () => {
      const middleware = vi.fn(async (_ctx: unknown, next: () => Promise<void>) => next())
      const enqueued = vi.fn()
      q.pipeline('enqueue', middleware, { phase: 'guard' })
      q.events.on('job:enqueued', enqueued)

      await failure(q.enqueue(email, { to: 'nope' }))
      await failure(q.enqueue(count, { n: 'x' } as any))

      expect(middleware).not.toHaveBeenCalled()
      expect(enqueued).not.toHaveBeenCalled()
      expect(await stored()).toEqual([])
    })

    it('passes the validated payload to enqueue middleware', async () => {
      const seen = vi.fn()
      q.pipeline('enqueue', async (ctx, next) => {
        seen(ctx.job.payload)
        await next()
      }, { phase: 'guard' })
      await q.enqueue(email, { to: 'a@example.com', subject: '  Hi  ' })
      expect(seen).toHaveBeenCalledWith({ to: 'a@example.com', subject: 'Hi' })
    })

    it('lets an error thrown by the validator itself through unchanged', async () => {
      const boom = new Error('lookup timeout')
      const broken = defineJob('broken', {
        '~standard': { version: 1, vendor: 'test', validate: () => Promise.reject(boom) },
      })
      await expect(q.enqueue(broken, {})).rejects.toBe(boom)
      expect(await stored()).toEqual([])
    })
  })

  describe('default options', () => {
    const report = defineJob('report', z.object({}), { queue: 'slow', priority: 5, maxRetries: 9 })

    it('applies the defaults, and a call option wins over them', async () => {
      const a = await q.enqueue(report, {})
      const b = await q.enqueue(report, {}, { priority: 1, maxRetries: undefined })
      const [c] = await q.enqueueBulk([{ name: report, payload: {}, opts: { queue: 'fast' } }])

      expect(await backend.getJob(a)).toMatchObject({ queue: 'slow', priority: 5, maxRetries: 9 })
      expect(await backend.getJob(b)).toMatchObject({ queue: 'slow', priority: 1, maxRetries: 9 })
      expect(await backend.getJob(c!)).toMatchObject({ queue: 'fast', priority: 5, maxRetries: 9 })
    })

    it('clears the default deadline when the call passes null', async () => {
      const job = defineJob('deadline', z.object({}), { deadline: new Date(Date.now() + 60_000) })
      const id = await q.enqueue(job, {}, { deadline: null } as any)

      expect(await backend.getJob(id)).toMatchObject({ deadline: undefined })
    })

    it('captures call options before async validation completes', async () => {
      const opts = { queue: 'original' }
      const enqueued = q.enqueue(count, { n: 1 }, opts)
      opts.queue = 'changed'

      expect(await backend.getJob(await enqueued)).toMatchObject({ queue: 'original' })
    })
  })

  describe('PayloadValidationError', () => {
    it('carries a stable code, the job name and the issue paths', async () => {
      const order = defineJob('order', z.object({ items: z.array(z.object({ qty: z.number() })), note: z.string() }))
      const err = await failure(q.enqueue(order, { items: [{ qty: 1 }, { qty: 'two' }] } as any))

      expect(err).toBeInstanceOf(ExyronError)
      expect(err.code).toBe('INVALID_PAYLOAD')
      expect(err.jobName).toBe('order')
      expect(err.issues).toEqual([
        { path: ['items', 1, 'qty'], received: 'string' },
        { path: ['note'], received: 'nothing' },
      ])
      expect(err.message).toContain('items.1.qty (received string), note (received nothing)')
    })

    it('reports a payload rejected as a whole', async () => {
      const err = await failure(q.enqueue(email, null as any))
      expect(err.issues).toEqual([{ path: [], received: 'null' }])
      expect(err.message).toContain('(payload) (received null)')
    })

    it('reports an unknown received kind when a rejected property throws on reread', async () => {
      let reads = 0
      const payload = {
        get to() {
          if (++reads === 2) throw new Error('second read')
          return 'invalid email'
        },
      }

      const err = await failure(q.enqueue(email, payload))
      expect(err.issues).toEqual([{ path: ['to'], received: 'unknown' }])
    })

    it('never exposes payload values, even when the library quotes them', async () => {
      const secret = 'hunter2-private'
      const tier = defineJob('tier', z.object({ tier: z.enum(['free', 'paid']) }))
      // Guard the premise: this library message does contain the value.
      expect(tier.schema.safeParse({ tier: secret }).error!.message).toContain(secret)

      const errors = [
        await failure(q.enqueue(tier, { tier: secret } as any)),
        await failure(q.enqueue(count, { n: secret } as any)),
        await failure(q.enqueueBulk([{ name: tier, payload: { tier: secret } as any }])),
      ]
      for (const err of errors) {
        expect(err.message + err.stack + JSON.stringify(err)).not.toContain(secret)
        expect(err.cause).toBeUndefined()
      }
    })

    it('shortens the message, not the issue list, when many values fail', async () => {
      const list = defineJob('list', z.array(z.number()))
      const err = await failure(q.enqueue(list, Array(50).fill('x') as any))
      expect(err.issues).toHaveLength(50)
      expect(err.message).toContain('and 45 more')
    })
  })

  describe('enqueueBulk', () => {
    it('stores validated output for definitions and leaves string items alone', async () => {
      const ids = await q.enqueueBulk([
        { name: email, payload: { to: 'a@example.com' } },
        { name: count, payload: { n: 1 } },
        { name: 'plain', payload: { anything: true } },
      ])
      const payloads = await Promise.all(ids.map(async id => (await backend.getJob(id))!.payload))
      expect(payloads).toEqual([
        { to: 'a@example.com', subject: 'Hello' },
        { n: 1, runs: 1 },
        { anything: true },
      ])
    })

    it('captures routing options and metadata for both forms in a mixed batch', async () => {
      const plainOpts = { tenantId: 'plain-tenant', meta: { source: 'plain' } }
      const typedOpts = { tenantId: 'typed-tenant', meta: { source: 'typed' } }
      const enqueued = q.enqueueBulk([
        { name: 'plain', payload: {}, opts: plainOpts },
        { name: count, payload: { n: 1 }, opts: typedOpts },
      ])
      plainOpts.tenantId = 'changed'
      plainOpts.meta.source = 'changed'
      typedOpts.tenantId = 'changed'
      typedOpts.meta.source = 'changed'

      const [plainId, typedId] = await enqueued
      expect(await backend.getJob(plainId!)).toMatchObject({ tenantId: 'plain-tenant', meta: { source: 'plain' } })
      expect(await backend.getJob(typedId!)).toMatchObject({ tenantId: 'typed-tenant', meta: { source: 'typed' } })
    })

    it('captures dates and inherited options for both forms in a mixed batch', async () => {
      class Tenant {
        deadline = new Date(1000)
        get tenantId() {
          return 'inherited'
        }
      }
      const plainOpts = new Tenant()
      const typedOpts = new Tenant()
      const enqueued = q.enqueueBulk([
        { name: 'plain', payload: {}, opts: plainOpts },
        { name: count, payload: { n: 1 }, opts: typedOpts },
      ])
      plainOpts.deadline.setTime(2000)
      typedOpts.deadline.setTime(2000)

      for (const id of await enqueued) {
        expect(await backend.getJob(id)).toMatchObject({ tenantId: 'inherited', deadline: new Date(1000) })
      }
    })

    it('stores nothing if one item fails, and names the first failing item', async () => {
      const err = await failure(
        q.enqueueBulk([
          { name: 'plain', payload: {} },
          { name: count, payload: { n: 'slow to fail' } as any },
          { name: email, payload: { to: 'fails at once' } },
        ]),
      )
      expect(err).toMatchObject({ jobName: 'count', itemIndex: 1 })
      expect(await stored()).toEqual([])
    })

    it('rejects an invalid first item while a later validation is still pending', async () => {
      const validate = vi.fn(() => new Promise<never>(() => {}))
      const stalled = defineJob('stalled', {
        '~standard': { version: 1, vendor: 'test', validate },
      })

      const err = await failure(q.enqueueBulk([
        { name: email, payload: { to: 'invalid' } },
        { name: stalled, payload: {} },
      ]))

      expect(err).toMatchObject({ jobName: email.name, itemIndex: 0 })
      expect(validate).toHaveBeenCalledOnce()
      expect(await stored()).toEqual([])
    })
  })

  describe('ctx.enqueue', () => {
    it.each(['processNext', 'startWorker'])('validates a definition inside a handler under %s', async mode => {
      q.handle('parent', async ctx => {
        await ctx.enqueue(count, { n: 3 }, { priority: 2 })
        await ctx.enqueue('plain', { raw: true })
      })
      await q.enqueue('parent', {})
      if (mode === 'processNext') await q.processNext('parent')
      else q.startWorker('parent', { pollInterval: 5 })

      await vi.waitFor(async () => {
        const jobs = await stored()
        expect(jobs.find(j => j.name === 'count')).toMatchObject({ payload: { n: 3, runs: 1 }, priority: 2 })
        expect(jobs.find(j => j.name === 'plain')).toMatchObject({ payload: { raw: true } })
      })
      expect(validateCount).toHaveBeenCalledTimes(1)
    })

    it('dead-letters the parent without retrying when the child payload is bad', async () => {
      q.handle('parent', async ctx => ctx.enqueue(count, {} as any))
      const id = await q.enqueue('parent', {})
      await q.processNext('parent')

      expect(await backend.getJob(id)).toMatchObject({ status: 'dead', attempt: 1 })
      expect(await stored()).toHaveLength(1)
    })
  })

  it('lets string and definition forms of one job name interoperate', async () => {
    const seen = vi.fn()
    q.handle('email.send', async ctx => seen(ctx.job.payload))
    await q.enqueue(email, { to: 'a@example.com' })
    await q.enqueue('email.send', { unchecked: 1 })
    await q.processNext('email.send')
    await q.processNext('email.send')
    expect(seen.mock.calls).toEqual([[{ to: 'a@example.com', subject: 'Hello' }], [{ unchecked: 1 }]])
  })
})
