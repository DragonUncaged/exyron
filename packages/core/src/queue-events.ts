/**
 * Cross-process event listener for Exyron.
 *
 * Unlike q.events.on() which is in-process only, QueueEvents works across
 * multiple servers/processes via Redis Pub/Sub + Stream backup.
 *
 * Primary path: SUBSCRIBE exyron:{queue}:events -> instant delivery via Pub/Sub.
 * On reconnect: XREAD from the last event seen, to catch up on missed ones.
 * An event carries no result: it is read from the job, if anybody listens for it.
 *
 * Requires 1 dedicated Redis connection (SUBSCRIBE blocks the connection) and
 * 1 command connection for results and the catch-up.
 *
 * Usage:
 *   const events = new QueueEvents({ url: 'redis://localhost:6379', queue: 'emails' })
 *   await events.start()
 *   events.on('completed', (data) => console.log('Job done:', data.jobId))
 *   await events.stop()
 */

export interface QueueEventsOpts {
  /** Redis URL */
  url: string
  /** Queue name to subscribe to */
  queue: string
  /** Key prefix (default: 'exyron') */
  prefix?: string
  /** Stream MAXLEN for backup (default: 500) */
  streamMaxLen?: number
}

export type QueueEventType = 'completed' | 'failed' | 'stalled' | 'progress' | 'active' | 'enqueued'

export interface QueueEventData {
  event: QueueEventType
  jobId: string
  /** The result of a completed job. Not set if the job returned none or its record is gone. */
  result?: unknown
  error?: string
  data?: unknown
  timestamp: number
}

export type QueueEventHandler = (data: QueueEventData) => void

interface DeliverySession {
  line: Promise<unknown>
  lastStreamId: string
  subscriptionGeneration: number
  pending: Map<string, Promise<QueueEventData | undefined>>
}

function compareStreamIds(left: string, right: string): number {
  const [leftTime, leftSequence] = left.split('-')
  const [rightTime, rightSequence] = right.split('-')
  const timeOrder = BigInt(leftTime!) - BigInt(rightTime!)
  return Number(timeOrder === 0n ? BigInt(leftSequence!) - BigInt(rightSequence!) : timeOrder)
}

export class QueueEvents {
  private subClient: any = null      // SUBSCRIBE connection (dedicated, blocked)
  private cmdClient: any = null      // Command connection for results and XREAD
  /** By event, `*`, or `job <id>` for whoever waits for that job */
  private handlers = new Map<string, Set<QueueEventHandler>>()
  private delivery: DeliverySession | undefined
  private channel: string
  private streamKey: string
  private jobPrefix: string

  constructor(private opts: QueueEventsOpts) {
    const prefix = opts.prefix ?? 'exyron'
    this.channel = `${prefix}:${opts.queue}:events`
    this.streamKey = `${prefix}:${opts.queue}:events:stream`
    this.jobPrefix = `${prefix}:job:`
  }

  on(event: QueueEventType | '*', handler: QueueEventHandler): void {
    this.listen(event, handler)
  }

  private listen(event: string, handler: QueueEventHandler): void {
    if (!this.handlers.has(event)) this.handlers.set(event, new Set())
    this.handlers.get(event)!.add(handler)
  }

  off(event: string, handler: QueueEventHandler): void {
    const handlers = this.handlers.get(event)
    handlers?.delete(handler)
    if (handlers?.size === 0) this.handlers.delete(event)
  }

  async start(): Promise<void> {
    const delivery: DeliverySession = {
      line: Promise.resolve(),
      lastStreamId: '0-0',
      subscriptionGeneration: 0,
      pending: new Map(),
    }
    this.delivery = delivery

    // Create ioredis instances
    const IORedis = (await import('ioredis')).default
    const Redis = (IORedis as any).default ?? IORedis
    if (this.delivery !== delivery) return

    // Their commands wait for a lost connection however long that takes, so that no event or result is left out
    const subClient = this.subClient = new Redis(this.opts.url, { maxRetriesPerRequest: null, autoResubscribe: false })
    const cmdClient = this.cmdClient = new Redis(this.opts.url, { maxRetriesPerRequest: null })

    // Wait for both connections to be ready
    await Promise.all([
      this.waitForReady(subClient),
      this.waitForReady(cmdClient),
    ])
    if (this.delivery !== delivery) return

    // Where the first catch-up begins
    const [latest] = await cmdClient.xrevrange(this.streamKey, '+', '-', 'COUNT', 1)
    if (this.delivery !== delivery) return
    delivery.lastStreamId = latest?.[0] ?? '0-0'

    subClient.on('message', (_ch: string, message: string) => {
      if (this.delivery !== delivery) return
      let id: string
      let data: QueueEventData
      try {
        const { streamId, event, jobId, error, ts } = JSON.parse(message)
        if (typeof streamId !== 'string' || !/^\d+-\d+$/.test(streamId)) return
        id = streamId
        data = { event, jobId, error, timestamp: Number(ts ?? 0) }
      } catch { return /* ignore malformed messages */ }
      delivery.pending.set(id, this.withResult(data))
      this.queueUp(delivery, () => this.deliver(delivery, id))
    })
    subClient.on('ready', () => {
      if (this.delivery !== delivery) return
      delivery.subscriptionGeneration++
      // Not left to ioredis, which does not catch its failure. The catch-up waits for the answer.
      subClient.subscribe(this.channel).catch(() => {})
      this.queueUp(delivery, () => this.catchUpFromStream(delivery))
    })
    const subscribed = subClient.subscribe(this.channel)
    this.queueUp(delivery, async () => {
      await subscribed
      await this.catchUpFromStream(delivery)
    })
    await subscribed
  }

  async stop(): Promise<void> {
    const delivery = this.delivery
    for (const client of [this.subClient, this.cmdClient]) {
      if (client?.status === 'ready') await client.quit().catch(() => {})
      else client?.disconnect()
    }
    if (this.delivery === delivery) this.subClient = this.cmdClient = null
    // Not for a command on a lost connection, which is never answered. What has its result by now is delivered.
    await Promise.race([delivery?.line, new Promise(resolve => setTimeout(resolve))])
    if (this.delivery === delivery) this.delivery = undefined
  }

  /** Wait for a specific job to complete or fail. Settles at once if it already has. */
  async waitUntilFinished(jobId: string, timeoutMs = 30000): Promise<unknown> {
    return new Promise((resolve, reject) => {
      const settle = (data: Pick<QueueEventData, 'event' | 'result' | 'error'>) => {
        cleanup()
        if (data.event === 'completed') resolve(data.result)
        else reject(new Error(data.error || 'Job failed'))
      }
      const cleanup = () => {
        clearTimeout(timer)
        this.off(`job ${jobId}`, settle)
      }
      const timer = setTimeout(() => {
        cleanup()
        reject(new Error(`Job ${jobId} did not finish within ${timeoutMs}ms`))
      }, timeoutMs)

      this.listen(`job ${jobId}`, settle)
      // Its event may have passed before
      this.cmdClient?.hmget(this.jobPrefix + jobId, 'status', 'result', 'error').then(([status, result, error]: Array<string | null>) => {
        if (status === 'completed') settle({ event: 'completed', result: this.parseResult(result) })
        if (status === 'dead' || status === 'failed') settle({ event: 'failed', error: error || undefined })
      }).catch(() => {}) // the event is still waited for
    })
  }

  private handlersOf(data: QueueEventData): QueueEventHandler[] {
    return [data.event, '*', `job ${data.jobId}`].flatMap(key => [...this.handlers.get(key) ?? []])
  }

  /** The event with its result, which is read from the job's record. Nothing if nobody listens. */
  private async withResult(data: QueueEventData): Promise<QueueEventData | undefined> {
    if (this.handlersOf(data).length === 0) return undefined
    if (data.event !== 'completed') return data
    const result = await this.cmdClient?.hget(this.jobPrefix + data.jobId, 'result').catch(() => null)
    return { ...data, result: this.parseResult(result) }
  }

  private queueUp(delivery: DeliverySession, step: () => Promise<void>): void {
    delivery.line = delivery.line.then(() => {
      if (this.delivery === delivery) return step()
    }).catch(() => {}) // a catch-up is best effort
  }

  private async deliver(delivery: DeliverySession, streamId: string): Promise<void> {
    const read = delivery.pending.get(streamId)
    delivery.pending.delete(streamId)
    if (!read || compareStreamIds(streamId, delivery.lastStreamId) <= 0) return
    const data = await read
    if (this.delivery !== delivery) return
    delivery.lastStreamId = streamId
    if (!data) return
    for (const handler of this.handlersOf(data)) {
      try { handler(data) } catch { /* handler error must not break others */ }
    }
  }

  private async catchUpFromStream(delivery: DeliverySession): Promise<void> {
    let generation: number
    // A catch-up counts only if the subscription held from before the read until the answer to PING.
    do {
      if (this.delivery !== delivery) return
      generation = delivery.subscriptionGeneration
      await this.subClient?.subscribe(this.channel)
      if (this.delivery !== delivery) return
      const [stream] = await this.cmdClient?.xread('STREAMS', this.streamKey, delivery.lastStreamId) ?? []
      if (this.delivery !== delivery) return
      const entries: Array<[string, string[]]> = stream?.[1] ?? []
      for (const [id, [, event, , jobId, , error]] of entries) {
        if (delivery.pending.has(id)) continue
        delivery.pending.set(id, this.withResult({
          event: event as QueueEventType,
          jobId: jobId!,
          error,
          timestamp: Math.floor(parseInt(id, 10) / 1000),
        }))
      }
      // Answered after every message sent before it, so those that the stream has dropped since are in the map too
      await this.subClient?.ping()
    } while (generation !== delivery.subscriptionGeneration)

    if (this.delivery !== delivery) return
    for (const id of [...delivery.pending.keys()].sort(compareStreamIds)) await this.deliver(delivery, id)
  }

  private parseResult(value: string | null | undefined): unknown {
    if (!value) return undefined
    try { return JSON.parse(value) } catch { return value }
  }

  private waitForReady(client: any): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      if (client.status === 'ready') { resolve(); return }
      const onReady = () => { client.off('error', onError); resolve() }
      const onError = (err: Error) => { client.off('ready', onReady); reject(err) }
      client.once('ready', onReady)
      client.once('error', onError)
    })
  }
}
