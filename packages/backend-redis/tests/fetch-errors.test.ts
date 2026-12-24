import { randomUUID } from 'node:crypto'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { Exyron } from '../../core/src/index.js'
import { gate, until } from '../../core/tests/support/lifecycle-suite.js'
import { redis } from '../src/index.js'
import { REDIS_URL, sleep, testArea } from './support.js'

describe.skipIf(!REDIS_URL)('Redis: a user who may not run the blocking fetch', () => {
  const user = `limited-${randomUUID()}`
  let area: ReturnType<typeof testArea>
  let q: Exyron
  let userCreated = false

  beforeEach(async () => {
    area = testArea()
    const password = randomUUID()
    await area.raw.call('ACL', 'SETUSER', user, 'on', `>${password}`, `~${area.prefix}:*`, `&${area.prefix}:*`, '+@all', '-brpoplpush')
    userCreated = true
    const url = new URL(REDIS_URL!)
    url.username = user
    url.password = password
    q = new Exyron()
    q.use(redis({ url: url.toString(), keyPrefix: area.prefix }))
    await q.start()
  })

  afterEach(async () => {
    try {
      await q?.stop({ timeout: 0 })
    } finally {
      try {
        if (userCreated) await area.raw.call('ACL', 'DELUSER', user)
      } finally {
        await area?.close()
      }
    }
  })

  it('is told so by the worker, which waits between attempts and recovers', async () => {
    const errors: Array<{ queue: string; error: Error }> = []
    q.events.on('queue:fetch-error', event => { errors.push(event.data as typeof errors[number]) })
    const ran = gate()
    q.handle('work', async () => { ran.open() })
    q.startWorker('work')

    await until(() => errors.length > 0, 'the failure is reported')
    expect(errors[0]).toMatchObject({ queue: 'work', error: { message: expect.stringMatching(/NOPERM.*brpoplpush/) } })
    await sleep(500)
    expect(errors).toHaveLength(1)

    await area.raw.call('ACL', 'SETUSER', user, '+brpoplpush')
    await sleep(700) // past the pause, so that the worker is blocked by now
    await q.enqueue('work', {})
    await ran.opened
    expect(errors).toHaveLength(1)
  })
})
