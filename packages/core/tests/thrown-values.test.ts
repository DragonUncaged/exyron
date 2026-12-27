import { afterEach, describe, expect, it } from 'vitest'
import { Exyron } from '../src/kernel.js'
import type { BackendAdapter } from '../src/types.js'
import { sqlite } from '../../backend-sqlite/src/index.js'

const refused = () => new AggregateError([
  new Error('connect ECONNREFUSED ::1:1'),
  new Error('connect ECONNREFUSED 127.0.0.1:1'),
])
const bothRefused = 'connect ECONNREFUSED ::1:1; connect ECONNREFUSED 127.0.0.1:1'

const unreadable = () => {
  const error = new Error('x')
  void error.stack // made on first use, and the test runner's way to make it reads the message
  return Object.defineProperty(error, 'message', { get() { throw new Error('getter') } })
}

/** What is thrown, the text it leaves, and the category that decides about a retry */
const thrown: Array<[string, () => unknown, string, string]> = [
  ['a bundle without a message', refused, bothRefused, 'unknown'],
  ['a bundle about something invalid', () => new AggregateError([new Error('invalid address')]), 'invalid address', 'unknown'],
  ['an empty message', () => new TypeError(''), 'TypeError', 'unknown'],
  ['an empty message and a category', () => Object.assign(new Error(''), { category: 'fatal' }), 'Error', 'fatal'],
  ['a message that is no text', () => Object.assign(new Error(), { message: undefined }), 'Error', 'unknown'],
  ['a message that throws', unreadable, 'Error', 'unknown'],
  ['an object with a message', () => ({ message: 'invalid address', category: 'fatal' }), 'invalid address', 'unknown'],
  ['an object without a prototype', () => Object.create(null), 'Unknown error', 'unknown'],
  // These said enough before, and stay as they were
  ['an error', () => new Error('connect ECONNREFUSED 127.0.0.1:1'), 'connect ECONNREFUSED 127.0.0.1:1', 'transient'],
  ['an invalid input', () => new Error('Invalid address'), 'Invalid address', 'validation'],
  ['a text', () => 'rate limit reached', 'rate limit reached', 'rate-limit'],
  ['null', () => null, 'null', 'unknown'],
]

describe.each(['processNext', 'a worker'])('what a handler throws under %s', runner => {
  let q: Exyron

  afterEach(() => q.stop())

  /** Runs a job whose handler throws, once, and gives the job and the events about it */
  async function fail(value: () => unknown, maxRetries: number) {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.handle('fail', async () => { throw value() })
    const events: Record<string, Record<string, unknown>> = {}
    const failed = new Promise<void>(resolve => {
      for (const name of ['job:retry', 'job:dead', 'job:failed']) {
        q.events.on(name, event => {
          events[name] = event.data as Record<string, unknown>
          if (name === 'job:failed') resolve() // the last of them
        })
      }
    })
    await q.start()
    const id = await q.enqueue('fail', {}, { queue: 'work', maxRetries, backoff: 'fixed', backoffBase: 2000 })
    if (runner === 'a worker') q.startWorker('work', { pollInterval: 1 })
    else await q.processNext('work')
    await failed
    const job = await (q.getExposed('backend') as unknown as BackendAdapter).getJob(id)
    return { job: job!, events }
  }

  it.each(thrown)('leaves a readable error for %s', async (_what, value, text, category) => {
    const { job, events } = await fail(value, 1)
    expect(job).toMatchObject({ status: 'dead', error: { message: text } })
    expect(events['job:failed']!['error']).toBe(text)
    expect(events['job:dead']!['error']).toMatchObject({ message: text, category })
  })

  it('says why in the event about a retry', async () => {
    const { job, events } = await fail(refused, 2)
    expect(job.error).toMatchObject({ message: bothRefused })
    expect(events['job:retry']!['error']).toBe(bothRefused)
  })
})
