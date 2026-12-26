import { expect, it, vi } from 'vitest'
import { RedisBackendAdapter } from '../src/adapter.js'

const connections = vi.hoisted(() => ({ blocking: undefined as { disconnected: boolean } | undefined }))

vi.mock('ioredis', async () => {
  const { EventEmitter } = await import('node:events')
  return {
    default: class extends EventEmitter {
      status = 'connecting'
      disconnected = false
      private rejectConnect?: (err: Error) => void

      constructor(opts: { connectionName?: string }) {
        super()
        if (opts.connectionName) {
          connections.blocking = this
        } else {
          queueMicrotask(() => {
            this.status = 'ready'
            this.emit('ready')
          })
        }
      }

      connect(): Promise<void> {
        return new Promise((_, reject) => { this.rejectConnect = reject })
      }

      defineCommand(): void {}

      async get(): Promise<string> { return '{"major":1,"minor":0}' }

      async claimJobs(): Promise<[]> { return [] }

      async quit(): Promise<void> {}

      disconnect(): void {
        this.disconnected = true
        this.rejectConnect?.(new Error('connection closed'))
      }
    },
  }
})

it('closes a blocking connection that never became ready', async () => {
  vi.useFakeTimers()
  const backend = new RedisBackendAdapter()
  try {
    await backend.connect()
    const claim = backend.blockingDequeue('work', 60_000).catch(() => [])
    await vi.advanceTimersByTimeAsync(0)
    expect(connections.blocking).toBeDefined()
    let disconnected = false
    const stopping = backend.disconnect().then(() => { disconnected = true })
    await vi.advanceTimersByTimeAsync(6000)
    expect(disconnected).toBe(true)
    expect(connections.blocking?.disconnected).toBe(true)
    await stopping
    expect(await claim).toEqual([])
  } finally {
    vi.useRealTimers()
  }
})
