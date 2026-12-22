import { describe, it, expectTypeOf } from 'vitest'
import { z } from 'zod'
import { Modulq, defineJob } from '../src/index.js'
import type { EnqueueOpts, Job, JobContext, JobHandler, JobInput, JobOutput, StandardSchemaV1 } from '../src/index.js'

const q = new Modulq()

const email = defineJob(
  'email.send',
  z.object({ to: z.string(), retries: z.string().transform(Number), subject: z.string().default('Hi') }),
)
const handWritten = defineJob('count', {} as StandardSchemaV1<{ n: string }, { n: number }>)

type EmailInput = { to: string; retries: string; subject?: string | undefined }
type EmailOutput = { to: string; retries: number; subject: string }

describe('definitions', () => {
  it('separate the schema input from its output', () => {
    expectTypeOf<JobInput<typeof email>>().toEqualTypeOf<EmailInput>()
    expectTypeOf<JobOutput<typeof email>>().toEqualTypeOf<EmailOutput>()
    expectTypeOf<JobInput<typeof handWritten>>().toEqualTypeOf<{ n: string }>()
    expectTypeOf<JobOutput<typeof handWritten>>().toEqualTypeOf<{ n: number }>()
  })

  it('check the payload at enqueue', () => {
    expectTypeOf(q.enqueue(email, { to: 'a', retries: '1' }, { priority: 1 })).toEqualTypeOf<Promise<string>>()
    // @ts-expect-error missing fields
    q.enqueue(email, {})
    // @ts-expect-error wrong field type
    q.enqueue(email, { to: 1, retries: '1' })
    // @ts-expect-error output type given where the input type is expected
    q.enqueue(email, { to: 'a', retries: 1 })
    // @ts-expect-error unknown field
    q.enqueue(email, { to: 'a', retries: '1', extra: true })
    // @ts-expect-error hand-written schema
    q.enqueue(handWritten, { n: 1 })
    // @ts-expect-error unknown option
    q.enqueue(handWritten, { n: '1' }, { nope: 1 })
  })

  it('type the handler payload and ctx.enqueue without a cast', () => {
    q.handle(email, async ctx => {
      expectTypeOf(ctx.job.payload).toEqualTypeOf<EmailOutput>()
      expectTypeOf(ctx.job.id).toBeString()
      // @ts-expect-error not in the schema
      ctx.job.payload.missing
      await ctx.enqueue(handWritten, { n: '1' })
      // @ts-expect-error wrong payload inside a handler
      await ctx.enqueue(handWritten, { n: 1 })
    })
    q.handle(handWritten, async ctx => expectTypeOf(ctx.job.payload).toEqualTypeOf<{ n: number }>())
    // An untyped handler, such as schemaVersioning.versioned(), still fits.
    q.handle(email, (async () => {}) as JobHandler)
  })

  it('check each enqueueBulk item against its own definition', () => {
    q.enqueueBulk([
      { name: email, payload: { to: 'a', retries: '1' } },
      { name: handWritten, payload: { n: '1' }, opts: { priority: 1 } },
      { name: 'plain', payload: 42 },
    ])
    q.enqueueBulk(['1', '2'].map(n => ({ name: handWritten, payload: { n } })))
    q.enqueueBulk([
      { name: email, payload: { to: 'a', retries: '1' } },
      // @ts-expect-error wrong payload for this item
      { name: handWritten, payload: { n: 1 } },
    ])
    // @ts-expect-error wrong payload in a mapped list
    q.enqueueBulk([1, 2].map(n => ({ name: handWritten, payload: { n } })))
  })
})

describe('string form', () => {
  it('keeps its types', () => {
    q.handle('plain', async ctx => {
      expectTypeOf(ctx).toEqualTypeOf<JobContext>()
      expectTypeOf(ctx.job.payload).toBeUnknown()
      await ctx.enqueue('other', 42)
    })
    q.handle('plain', async (ctx: JobContext) => ctx.job.id, { concurrency: 2 })
    expectTypeOf(q.enqueue('plain', { any: 'thing' })).toEqualTypeOf<Promise<string>>()
    expectTypeOf<Job['payload']>().toBeUnknown()
    expectTypeOf<Parameters<Modulq['enqueue']>>().toEqualTypeOf<
      [name: string, payload: unknown, opts?: EnqueueOpts | undefined]
    >()
    expectTypeOf<Parameters<Modulq['handle']>[1]>().toEqualTypeOf<JobHandler>()

    const items: Array<{ name: string; payload: unknown; opts?: EnqueueOpts }> = []
    expectTypeOf(q.enqueueBulk(items)).toEqualTypeOf<Promise<string[]>>()
    const untyped = 'plain' as any
    q.enqueue(untyped, { any: 'thing' })
    q.handle(untyped, async ctx => expectTypeOf(ctx.job.payload).toBeUnknown())
  })
})
