import { gate } from '../../core/tests/support/lifecycle-suite.js'
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest'
import { grpcWorkers } from '../src/index.js'
import { Exyron } from '@exyron/core'
import type { BackendAdapter } from '@exyron/core'
import { sqlite } from '../../backend-sqlite/src/index.js'
import * as grpc from '@grpc/grpc-js'
import * as protoLoader from '@grpc/proto-loader'
import * as fs from 'node:fs'
import * as os from 'node:os'
import * as path from 'node:path'

function buildProtoContent(): string {
  return `
syntax = "proto3";

package exyron;

service WorkerService {
  rpc FetchJobs (FetchRequest) returns (FetchResponse);
  rpc Ack (AckRequest) returns (AckResponse);
  rpc Nack (NackRequest) returns (NackResponse);
  rpc Heartbeat (HeartbeatRequest) returns (HeartbeatResponse);
}

message FetchRequest {
  string queue = 1;
  int32 count = 2;
}

message JobMessage {
  string id = 1;
  string queue = 2;
  string name = 3;
  string payload = 4;
  string completion_token = 5;
  int32 attempt = 6;
  int32 max_retries = 7;
}

message FetchResponse {
  repeated JobMessage jobs = 1;
}

message AckRequest {
  string job_id = 1;
  string completion_token = 2;
}

message AckResponse {
  bool already_completed = 1;
}

message NackRequest {
  string job_id = 1;
  bool requeue = 2;
  int32 delay = 3;
  string reason = 4;
  string completion_token = 5;
}

message NackResponse {
  bool ok = 1;
}

message HeartbeatRequest {
  string worker_id = 1;
}

message HeartbeatResponse {
  bool ok = 1;
  int64 timestamp = 2;
}
`
}

interface GrpcClient {
  FetchJobs: (req: unknown, metadata: grpc.Metadata, cb: (err: grpc.ServiceError | null, res: unknown) => void) => void
  Ack: (req: unknown, metadata: grpc.Metadata, cb: (err: grpc.ServiceError | null, res: unknown) => void) => void
  Nack: (req: unknown, metadata: grpc.Metadata, cb: (err: grpc.ServiceError | null, res: unknown) => void) => void
  Heartbeat: (req: unknown, metadata: grpc.Metadata, cb: (err: grpc.ServiceError | null, res: unknown) => void) => void
  close: () => void
}

function createClient(port: number): GrpcClient {
  const protoContent = buildProtoContent()
  const tmpDir = os.tmpdir()
  const protoPath = path.join(tmpDir, `exyron-test-${Date.now()}.proto`)
  fs.writeFileSync(protoPath, protoContent)

  const packageDefinition = protoLoader.loadSync(protoPath, {
    keepCase: true,
    longs: Number,
    enums: String,
    defaults: true,
    oneofs: true,
  })

  try { fs.unlinkSync(protoPath) } catch (_e) { /* ignore */ }

  const proto = grpc.loadPackageDefinition(packageDefinition) as Record<string, unknown>
  const exyronPkg = proto['exyron'] as Record<string, unknown>
  const WorkerService = exyronPkg['WorkerService'] as grpc.ServiceClientConstructor

  return new WorkerService(
    `localhost:${port}`,
    grpc.credentials.createInsecure(),
  ) as unknown as GrpcClient
}

function callWithMeta<T>(
  method: (req: unknown, metadata: grpc.Metadata, cb: (err: grpc.ServiceError | null, res: T) => void) => void,
  req: unknown,
  token?: string,
): Promise<T> {
  return new Promise((resolve, reject) => {
    const metadata = new grpc.Metadata()
    if (token) {
      metadata.set('authorization', `Bearer ${token}`)
    }
    method(req, metadata, (err, res) => {
      if (err) reject(err)
      else resolve(res)
    })
  })
}

describe('gRPC Workers Plugin', () => {
  let q: Exyron
  let port: number
  let portCounter = 0

  beforeEach(async () => {
    portCounter++
    port = 49152 + (process.pid % 1000) * 10 + portCounter // unique per test + per process
  })

  afterEach(async () => {
    try { await q.stop() } catch (_e) { /* ignore */ }
  })

  it('stops fetching during the local drain while allowing ack and nack', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(grpcWorkers({ port }))
    await q.start()

    const started = gate()
    const finish = gate()
    const stopping = gate()
    q.events.on('kernel:stopping', () => stopping.open())
    q.handle('local', async () => { started.open(); await finish.opened })
    await q.enqueue('local', {})
    const local = q.processNext('local')
    await started.opened
    await q.enqueueBulk(['ack', 'nack', 'later'].map(name => ({ name, payload: {}, opts: { queue: 'remote' } })))

    const client = createClient(port)
    let stopped: Promise<unknown> | undefined
    try {
      const fetchJobs = (count: number) => callWithMeta<{ jobs: Array<{ id: string; completion_token: string }> }>(
        client.FetchJobs.bind(client), { queue: 'remote', count },
      )
      const { jobs: [ack, nack] } = await fetchJobs(2)
      stopped = q.stop({ timeout: Infinity })
      await stopping.opened
      expect(await fetchJobs(1)).toEqual({ jobs: [] })
      expect(await callWithMeta(client.Ack.bind(client), {
        job_id: ack!.id, completion_token: ack!.completion_token,
      })).toEqual({ already_completed: false })
      expect(await callWithMeta(client.Nack.bind(client), { job_id: nack!.id, requeue: true, completion_token: nack!.completion_token })).toEqual({ ok: true })
    } finally {
      client.close()
      finish.open()
      await Promise.all([stopped, local])
    }
  })

  it('starts server and accepts connections', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(grpcWorkers({ port, tokens: ['test-token'] }))
    await q.start()

    const client = createClient(port)
    try {
      const res = await callWithMeta<{ ok: boolean; timestamp: number }>(
        client.Heartbeat.bind(client),
        { worker_id: 'w1' },
        'test-token',
      )
      expect(res.ok).toBe(true)
      expect(res.timestamp).toBeGreaterThan(0)
    } finally {
      client.close()
    }
  })

  it('fetches enqueued jobs via gRPC', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(grpcWorkers({ port }))
    q.handle('send-email', async () => 'done')
    await q.start()

    await q.enqueue('send-email', { to: 'test@example.com' }, { queue: 'emails' })

    const client = createClient(port)
    try {
      const res = await callWithMeta<{ jobs: Array<{ id: string; name: string; queue: string; payload: string }> }>(
        client.FetchJobs.bind(client),
        { queue: 'emails', count: 5 },
      )
      expect(res.jobs).toHaveLength(1)
      expect(res.jobs[0]!.name).toBe('send-email')
      expect(res.jobs[0]!.queue).toBe('emails')
      expect(JSON.parse(res.jobs[0]!.payload)).toEqual({ to: 'test@example.com' })
    } finally {
      client.close()
    }
  })

  it('acks a job successfully', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(grpcWorkers({ port }))
    q.handle('task', async () => 'ok')
    await q.start()

    await q.enqueue('task', { data: 1 }, { queue: 'work' })

    const client = createClient(port)
    try {
      // Fetch job first
      const fetchRes = await callWithMeta<{ jobs: Array<{ id: string; completion_token: string }> }>(
        client.FetchJobs.bind(client),
        { queue: 'work', count: 1 },
      )
      expect(fetchRes.jobs).toHaveLength(1)

      const job = fetchRes.jobs[0]!

      // Ack the job
      const ackRes = await callWithMeta<{ already_completed: boolean }>(
        client.Ack.bind(client),
        { job_id: job.id, completion_token: job.completion_token },
      )
      expect(ackRes.already_completed).toBe(false)
    } finally {
      client.close()
    }
  })

  it('rejects requests with invalid auth token', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(grpcWorkers({ port, auth: true, tokens: ['secret-token'] }))
    await q.start()

    const client = createClient(port)
    try {
      await expect(
        callWithMeta(
          client.Heartbeat.bind(client),
          { worker_id: 'w1' },
          'wrong-token',
        ),
      ).rejects.toThrow()
    } finally {
      client.close()
    }
  })

  it('nacks a job with requeue', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(grpcWorkers({ port }))
    q.handle('task', async () => 'ok')
    await q.start()

    await q.enqueue('task', { data: 1 }, { queue: 'work' })

    const client = createClient(port)
    try {
      // Fetch job
      const fetchRes = await callWithMeta<{ jobs: Array<{ id: string; completion_token: string }> }>(
        client.FetchJobs.bind(client),
        { queue: 'work', count: 1 },
      )
      const job = fetchRes.jobs[0]!

      // Nack with requeue
      const nackRes = await callWithMeta<{ ok: boolean }>(
        client.Nack.bind(client),
        { job_id: job.id, requeue: true, delay: 0, reason: 'retry later', completion_token: job.completion_token },
      )
      expect(nackRes.ok).toBe(true)
    } finally {
      client.close()
    }
  })

  it('a repeated nack does not take the job from the worker that has it now', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(grpcWorkers({ port }))
    await q.start()
    const id = await q.enqueue('task', {}, { queue: 'work' })
    const backend = q.getExposed('backend') as unknown as BackendAdapter

    const client = createClient(port)
    try {
      const fetchJob = async () => (await callWithMeta<{ jobs: Array<{ completion_token: string }> }>(
        client.FetchJobs.bind(client), { queue: 'work', count: 1 },
      )).jobs[0]!
      const nack = (request: Record<string, unknown>) =>
        callWithMeta(client.Nack.bind(client), { job_id: id, requeue: true, ...request })

      const first = await fetchJob()
      await nack({ reason: 'retry later', completion_token: first.completion_token })
      expect(await backend.getJob(id)).toMatchObject({ status: 'pending', attempt: 2, error: { message: 'retry later' } })
      const second = await fetchJob()
      expect(second.completion_token).not.toBe(first.completion_token)
      await nack({ completion_token: first.completion_token })
      expect(await backend.getJob(id)).toMatchObject({ status: 'active', attempt: 2 })
      await nack({ completion_token: second.completion_token })
      expect(await backend.getJob(id)).toMatchObject({ status: 'pending', attempt: 3, error: { message: 'retry later' } })

      const storageNack = vi.spyOn(backend, 'nack')
      await fetchJob()
      for (const request of [{}, { completion_token: '' }]) {
        await expect(nack(request)).rejects.toMatchObject({ code: grpc.status.INVALID_ARGUMENT })
        expect(await backend.getJob(id)).toMatchObject({ status: 'active', attempt: 3 })
      }
      expect(storageNack).not.toHaveBeenCalled()
    } finally {
      client.close()
    }
  })

  it('refuses an ack without a token, and announces only what the store accepted', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(grpcWorkers({ port }))
    await q.start()
    const seen: string[] = []
    for (const name of ['grpc:ack', 'grpc:nack', 'grpc:refused']) {
      q.events.on(name, event => { seen.push([name, (event.data as { action?: string }).action].filter(Boolean).join(' ')) })
    }
    const job_id = await q.enqueue('task', {}, { queue: 'work' })
    const client = createClient(port)
    try {
      const { jobs: [job] } = await callWithMeta<{ jobs: Array<{ completion_token: string }> }>(
        client.FetchJobs.bind(client), { queue: 'work', count: 1 },
      )
      const { completion_token } = job!
      const ack = (request: object) => callWithMeta(client.Ack.bind(client), { job_id, ...request })
      const nack = (request: object) => callWithMeta(client.Nack.bind(client), { job_id, ...request })

      const backend = q.getExposed('backend') as unknown as BackendAdapter
      for (const request of [{}, { completion_token: '' }]) {
        await expect(ack(request)).rejects.toMatchObject({ code: grpc.status.INVALID_ARGUMENT })
      }
      expect((await backend.getJob(job_id))!.status).toBe('active')
      expect(await ack({ completion_token: 'wrong' })).toEqual({ already_completed: true })
      expect(await nack({ completion_token: 'wrong' })).toEqual({ ok: false })
      expect(await ack({ completion_token })).toEqual({ already_completed: false })
      expect(await ack({ completion_token })).toEqual({ already_completed: true })
      expect(seen).toEqual(['grpc:refused ack', 'grpc:refused nack', 'grpc:ack', 'grpc:refused ack'])
    } finally {
      client.close()
    }
  })

  it('returns empty jobs array from empty queue', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(grpcWorkers({ port }))
    await q.start()

    const client = createClient(port)
    try {
      const res = await callWithMeta<{ jobs: unknown[] }>(
        client.FetchJobs.bind(client),
        { queue: 'empty-queue', count: 5 },
      )
      expect(res.jobs).toHaveLength(0)
    } finally {
      client.close()
    }
  })

  it.each([
    ['a refused connection', new AggregateError([new Error('connect ECONNREFUSED ::1:1'), new Error('connect ECONNREFUSED 127.0.0.1:1')]), 'connect ECONNREFUSED ::1:1; connect ECONNREFUSED 127.0.0.1:1'],
    ['an ordinary error', new Error('disk full'), 'disk full'],
  ])('says why a call failed for %s', async (_what, error, text) => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    const backend = { dequeue: vi.fn().mockRejectedValue(error), ack: vi.fn().mockRejectedValue(error), nack: vi.fn().mockRejectedValue(error) }
    q.use(grpcWorkers({ port }))
    await q.start()
    Object.assign(q.getExposed('backend')!, backend)

    const client = createClient(port)
    try {
      const job = { job_id: 'some-id', completion_token: 't' }
      for (const [method, request] of [[client.FetchJobs, { queue: 'work' }], [client.Ack, job], [client.Nack, job]] as const) {
        await expect(callWithMeta(method.bind(client), request)).rejects.toMatchObject({ code: grpc.status.INTERNAL, details: text })
      }
    } finally {
      client.close()
    }
  })
})
