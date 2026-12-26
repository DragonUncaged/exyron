import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { SQLiteBackendAdapter } from '@exyron/backend-sqlite'
import * as redisBackend from '@exyron/backend-redis'
import { Exyron, createJob } from '@exyron/core'
import type { BackendAdapter, EnqueueOpts, Job, JobStatus } from '@exyron/core'
import { parseStore } from '../src/store.js'
import { cells, cli } from './support/cli.js'
import type { Result } from './support/cli.js'
import { KINDS } from './support/stores.js'
import type { TestStore } from './support/stores.js'

const STATES: JobStatus[] = ['pending', 'scheduled', 'active', 'completed', 'failed', 'dead']

/** For the tests that fill a store with a thousand jobs: seconds on a busy machine, not the default five */
const LARGE_STORE_TIMEOUT = 60_000

/** A job as the tool prints it in a JSON document. */
const printed = (job: Job | null) => JSON.parse(JSON.stringify(job)) as Record<string, unknown>

for (const kind of KINDS) {
  describe.skipIf(kind.skip)(`${kind.name}: the commands`, () => {
    let area: TestStore
    let q: Exyron
    let backend: BackendAdapter
    let shown: string
    let second = 0

    /** A job with a creation time of its own, so that listings have one order. */
    function job(queue: string, name: string, payload: unknown, opts: EnqueueOpts = {}): Job {
      return { ...createJob(name, payload, { queue, ...opts }), createdAt: new Date(Date.UTC(2026, 0, 1, 12, 0, second++)) }
    }

    const exyron = (...args: string[]): Promise<Result> => cli([...args, '--store', area.store, ...area.options])

    /** A count the store keeps, or what the tool prints for one it does not keep. */
    const counted = <T>(state: JobStatus, amount: number, otherwise: T) => kind.counts.includes(state) ? amount : otherwise

    /** Everything the store holds, to show that a command changed nothing. */
    async function everything() {
      const jobs = (await backend.listJobs({ limit: 5000, sortOrder: 'asc' })).data
      const queues = await backend.listQueues!()
      return {
        jobs: jobs.map(printed),
        counts: await Promise.all(queues.sort().map(async name => [name, await backend.countJobs!(name)])),
      }
    }

    /**
     * emails: 2 pending, 1 scheduled, 1 active, 2 completed, 1 failed, 2 dead.
     * reports: 1 pending, and paused. imports: 1 dead.
     */
    async function fill() {
      const pending = [job('emails', 'send-welcome', { to: 'ada@example.com' }), job('emails', 'send-welcome', { to: 'bo@example.com' })]
      await backend.enqueueBulk(pending)
      const scheduled = job('emails', 'send-digest', { week: 1 })
      await backend.scheduleAt(scheduled, new Date(Date.now() + 3_600_000))

      const urgent = Array.from({ length: 6 }, (_, i) => job('emails', 'send-invoice', { invoice: `INV-${i + 1}` }, { priority: 9 }))
      await backend.enqueueBulk(urgent)
      const held = await backend.dequeue('emails', 6)
      expect(held.map(h => h.id)).toEqual(urgent.map(u => u.id))
      const token = (i: number) => ({ completionToken: held[i]!.completionToken })
      await backend.ack(held[0]!.id, held[0]!.completionToken, JSON.stringify({ sent: true }))
      await backend.ack(held[1]!.id, held[1]!.completionToken)
      await backend.nack(held[2]!.id, { requeue: false, reason: 'Template "invoice-v2" not found', ...token(2) })
      await backend.nack(held[3]!.id, { deadLetter: true, reason: 'SMTP 550: mailbox unavailable', ...token(3) })
      await backend.nack(held[4]!.id, { deadLetter: true, reason: 'SMTP 550: mailbox unavailable', ...token(4) })

      const report = job('reports', 'build-report', { month: '2026-01' })
      await backend.enqueue(report)
      await q.pause('reports')

      const row = job('imports', 'import-row', { row: 7 })
      await backend.enqueue(row)
      const [taken] = await backend.dequeue('imports', 1)
      await backend.nack(taken!.id, { deadLetter: true, reason: 'Row failed validation', completionToken: taken!.completionToken })

      return {
        pending: pending.map(p => p.id),
        scheduled: scheduled.id,
        completed: [urgent[0]!.id, urgent[1]!.id],
        failed: urgent[2]!.id,
        dead: [urgent[3]!.id, urgent[4]!.id],
        active: urgent[5]!.id,
        report: report.id,
        row: row.id,
        /** Every job of the emails queue, newest first, as `jobs list` shows them */
        emails: [...urgent.map(u => u.id).reverse(), scheduled.id, ...pending.map(p => p.id).reverse()],
      }
    }

    /** Dead-letters `count` new jobs of one queue and returns their ids, newest first. */
    async function deadJobs(queue: string, count: number): Promise<string[]> {
      const jobs = Array.from({ length: count }, (_, i) => job(queue, 'import-row', { row: i }))
      await backend.enqueueBulk(jobs)
      for (const held of await backend.dequeue(queue, count)) {
        await backend.nack(held.id, { deadLetter: true, reason: 'Row failed validation', completionToken: held.completionToken })
      }
      return jobs.map(j => j.id).reverse()
    }

    const total = async (queue: string, status: JobStatus) => (await backend.listJobs({ queue, status, limit: 0 })).total

    beforeEach(async () => {
      second = 0
      area = await kind.open()
      q = new Exyron()
      q.use(area.plugin())
      await q.start()
      backend = q.getExposed('backend') as unknown as BackendAdapter
      shown = parseStore(area.store).shown
    })

    afterEach(async () => {
      await q.stop({ timeout: 0 })
      await area.remove()
    })

    describe('queues', () => {
      it('lists every queue with its counts and whether it is paused', async () => {
        await fill()
        const result = await exyron('queues')

        expect(result).toMatchObject({ code: 0, stderr: '' })
        const [header, ...rows] = cells(result.stdout)
        expect(header).toEqual(['QUEUE', 'PENDING', 'SCHEDULED', 'ACTIVE', 'COMPLETED', 'FAILED', 'DEAD', 'PAUSED'])
        const row = (pending: number, scheduled: number, active: number, completed: number, failed: number, dead: number) =>
          [pending, scheduled, active, completed, failed, dead].map((amount, i) => String(counted(STATES[i]!, amount, '-')))
        expect(rows.slice(0, 3)).toEqual([
          ['emails', ...row(2, 1, 1, 2, 1, 2), 'no'],
          ['imports', ...row(0, 0, 0, 0, 0, 1), 'no'],
          ['reports', ...row(1, 0, 0, 0, 0, 0), 'yes'],
        ])
        const uncounted = STATES.filter(state => !kind.counts.includes(state))
        if (uncounted.length === 0) {
          expect(rows).toHaveLength(3)
        } else {
          expect(result.stdout).toContain(`- this store cannot count ${uncounted.slice(0, -1).join(', ')} or ${uncounted.at(-1)} jobs`)
        }
      })

      it('prints the same as one JSON document', async () => {
        await fill()
        const result = await exyron('queues', '--json')

        expect(result).toMatchObject({ code: 0, stderr: '' })
        const counts = (pending: number, scheduled: number, active: number, completed: number, failed: number, dead: number) =>
          Object.fromEntries([pending, scheduled, active, completed, failed, dead].map((amount, i) => [STATES[i], counted(STATES[i]!, amount, null)]))
        expect(JSON.parse(result.stdout)).toEqual({
          store: shown,
          queues: [
            { name: 'emails', paused: false, counts: counts(2, 1, 1, 2, 1, 2) },
            { name: 'imports', paused: false, counts: counts(0, 0, 0, 0, 0, 1) },
            { name: 'reports', paused: true, counts: counts(1, 0, 0, 0, 0, 0) },
          ],
        })
        expect(result.stdout.endsWith('}\n')).toBe(true)
      })

      it('says so when the store has no queues', async () => {
        expect(await exyron('queues')).toEqual({ code: 0, stdout: 'No queues.\n', stderr: '' })
        expect(JSON.parse((await exyron('queues', '--json')).stdout)).toEqual({ store: shown, queues: [] })
      })

      it('changes nothing', async () => {
        await fill()
        const before = await everything()
        await exyron('queues')
        await exyron('queues', '--json')
        expect(await everything()).toEqual(before)
      })
    })

    describe('jobs list', () => {
      it('lists the jobs of a queue, newest first', async () => {
        const ids = await fill()
        const result = await exyron('jobs', 'list', '--queue', 'emails')

        expect(result).toMatchObject({ code: 0, stderr: '' })
        const [header, ...rows] = cells(result.stdout)
        expect(header).toEqual(['ID', 'NAME', 'STATE', 'ATTEMPTS', 'CREATED', 'STARTED', 'FINISHED', 'ERROR'])
        expect(rows.slice(0, 9).map(row => row[0])).toEqual(ids.emails)
        expect(rows.slice(0, 9).map(row => row[2])).toEqual(['active', 'dead', 'dead', 'failed', 'completed', 'completed', 'scheduled', 'pending', 'pending'])
        const dead = rows[1]!
        expect(dead).toEqual([ids.dead[1], 'send-invoice', 'dead', '1/3', '2026-01-01T12:00:07Z', expect.stringMatching(/^\d{4}-.*Z$/), '-', 'SMTP 550: mailbox unavailable'])
        expect(rows[4]![6]).toMatch(/^\d{4}-.*Z$/)
        expect(rows.at(-1)).toEqual(['Showing 1 to 9 of 9 jobs in "emails".'])
      })

      it('prints whole jobs in its JSON document', async () => {
        const ids = await fill()
        const result = await exyron('jobs', 'list', '--queue', 'emails', '--json')

        expect(result).toMatchObject({ code: 0, stderr: '' })
        const listed = JSON.parse(result.stdout)
        expect(listed).toMatchObject({ store: shown, queue: 'emails', status: null, total: 9, limit: 20, offset: 0, hasMore: false })
        expect(listed.jobs).toEqual(await Promise.all(ids.emails.map(async id => printed(await backend.getJob(id)))))
        expect(listed.jobs[1]).toMatchObject({ id: ids.dead[1], status: 'dead', payload: { invoice: 'INV-5' }, error: { message: 'SMTP 550: mailbox unavailable' } })
      })

      it('lists the jobs in one state', async () => {
        const ids = await fill()
        const text = await exyron('jobs', 'list', '--queue', 'emails', '--status', 'dead')
        expect(cells(text.stdout).slice(1, 3).map(row => row[0])).toEqual([...ids.dead].reverse())
        expect(text.stdout).toContain('Showing 1 to 2 of 2 dead jobs in "emails".')
        expect((await exyron('jobs', 'list', '--queue', 'emails', '--status', 'failed')).stdout).toContain('Showing 1 to 1 of 1 failed job in "emails".')

        for (const [status, expected] of [['failed', [ids.failed]], ['active', [ids.active]], ['scheduled', [ids.scheduled]], ['pending', [...ids.pending].reverse()], ['completed', [...ids.completed].reverse()]] as const) {
          const listed = JSON.parse((await exyron('jobs', 'list', '--queue', 'emails', '--status', status, '--json')).stdout)
          expect(listed.jobs.map((j: Job) => j.id), status).toEqual(expected)
          expect(listed).toMatchObject({ status, total: expected.length })
        }
      })

      it('lists a page at a time and says where the next one starts', async () => {
        const ids = await fill()
        const first = await exyron('jobs', 'list', '--queue', 'emails', '--limit', '4')
        expect(cells(first.stdout).slice(1, 5).map(row => row[0])).toEqual(ids.emails.slice(0, 4))
        expect(first.stdout).toContain('Showing 1 to 4 of 9 jobs in "emails". Next page: --offset 4\n')

        const second = await exyron('jobs', 'list', '--queue', 'emails', '--limit', '4', '--offset', '4')
        expect(second.stdout).toContain('Showing 5 to 8 of 9 jobs in "emails". Next page: --offset 8\n')
        const last = JSON.parse((await exyron('jobs', 'list', '--queue', 'emails', '--limit', '4', '--offset', '8', '--json')).stdout)
        expect(last).toMatchObject({ total: 9, limit: 4, offset: 8, hasMore: false })
        expect([
          ...cells(first.stdout).slice(1, 5).map(row => row[0]),
          ...cells(second.stdout).slice(1, 5).map(row => row[0]),
          ...last.jobs.map((j: Job) => j.id),
        ]).toEqual(ids.emails)
      })

      it('says so when there is nothing to list', async () => {
        await fill()
        expect(await exyron('jobs', 'list', '--queue', 'nobody')).toEqual({ code: 0, stdout: 'No jobs in "nobody".\n', stderr: '' })
        expect((await exyron('jobs', 'list', '--queue', 'reports', '--status', 'dead')).stdout).toBe('No dead jobs in "reports".\n')
        expect((await exyron('jobs', 'list', '--queue', 'emails', '--offset', '50')).stdout).toBe('No jobs in "emails" from offset 50 on (9 in all).\n')
        expect(JSON.parse((await exyron('jobs', 'list', '--queue', 'nobody', '--json')).stdout)).toMatchObject({ total: 0, jobs: [], hasMore: false })
      })

      it('shortens a long error to fit its line', async () => {
        const failing = job('work', 'work', {})
        await backend.enqueue(failing)
        const [held] = await backend.dequeue('work', 1)
        await backend.nack(held!.id, { deadLetter: true, reason: `first line\nsecond line ${'x'.repeat(200)}`, completionToken: held!.completionToken })

        const lines = (await exyron('jobs', 'list', '--queue', 'work')).stdout.split('\n')
        expect(lines[1]).toMatch(/ {2}first line second line x+…$/)
        expect(lines[2]).toBe('')
      })
    })

    describe('jobs show', () => {
      it('shows the whole job', async () => {
        const ids = await fill()
        const result = await exyron('jobs', 'show', ids.dead[0]!)

        expect(result).toMatchObject({ code: 0, stderr: '' })
        const lines = result.stdout.split('\n')
        expect(lines.slice(0, 7)).toEqual([
          `id:        ${ids.dead[0]}`,
          'queue:     emails',
          'name:      send-invoice',
          'state:     dead',
          'attempt:   1 of 3',
          'priority:  9',
          'created:   2026-01-01T12:00:06Z',
        ])
        expect(lines).toEqual(expect.arrayContaining([
          'finished:  -',
          'timeout:   30000 ms',
          'error:     SMTP 550: mailbox unavailable',
          'payload:',
          '  {',
          '    "invoice": "INV-4"',
          '  }',
        ]))
      })

      it('shows the result of a finished job and the time a delayed one is due', async () => {
        const ids = await fill()
        const done = (await exyron('jobs', 'show', ids.completed[0]!)).stdout
        expect(done).toMatch(/\nstate: +completed\n/)
        expect(done).toMatch(/\nfinished: +\d{4}-.*Z\n/)
        expect(done).not.toContain('error')
        expect(done).toContain('result:\n  {\n    "sent": true\n  }\n')
        expect((await exyron('jobs', 'show', ids.scheduled)).stdout).toMatch(/\nrun at: +\d{4}-.*Z\n/)
      })

      it('prints the job as it is stored in its JSON document', async () => {
        const ids = await fill()
        for (const id of [ids.dead[0]!, ids.completed[0]!, ids.scheduled, ids.report]) {
          const result = await exyron('jobs', 'show', id, '--json')
          expect(result).toMatchObject({ code: 0, stderr: '' })
          expect(JSON.parse(result.stdout)).toEqual({ store: shown, job: printed(await backend.getJob(id)) })
        }
      })

      it('fails for a job that does not exist', async () => {
        await fill()
        expect(await exyron('jobs', 'show', 'no-such-job')).toEqual({ code: 1, stdout: '', stderr: 'error: no job with the id "no-such-job"\n' })
        expect(await exyron('jobs', 'show', 'no-such-job', '--json')).toEqual({ code: 1, stdout: '', stderr: 'error: no job with the id "no-such-job"\n' })
      })
    })

    describe('jobs retry', () => {
      it('puts failed and dead jobs back in their queue', async () => {
        const ids = await fill()
        const result = await exyron('jobs', 'retry', ids.failed, ids.dead[0]!)

        expect(result).toMatchObject({ code: 0, stderr: '' })
        expect(result.stdout.split('\n')[0]).toBe(`Store: ${shown}`)
        expect(cells(result.stdout).slice(1)).toEqual([
          ['RESULT', 'ID', 'DETAIL'],
          ['retried', ids.failed, 'send-invoice in "emails", was failed on attempt 1'],
          ['retried', ids.dead[0], 'send-invoice in "emails", was dead on attempt 1'],
          ['Retried 2 of 2 jobs.'],
        ])
        for (const id of [ids.failed, ids.dead[0]!]) {
          expect(await backend.getJob(id)).toMatchObject({ status: 'pending', attempt: 2 })
        }
        expect(await backend.getJob(ids.dead[1]!)).toMatchObject({ status: 'dead', attempt: 1 })
        // The jobs are there for a worker to take: both outrank the two that were waiting
        expect((await backend.dequeue('emails', 2)).map(held => held.id).sort()).toEqual([ids.failed, ids.dead[0]!].sort())
      })

      it('reports each job in its JSON document', async () => {
        const ids = await fill()
        const result = await exyron('jobs', 'retry', ids.dead[1]!, '--json')

        expect(result).toMatchObject({ code: 0, stderr: '' })
        expect(JSON.parse(result.stdout)).toEqual({
          store: shown,
          dryRun: false,
          retried: 1,
          refused: 0,
          jobs: [{ id: ids.dead[1], retried: true, queue: 'emails', name: 'send-invoice', status: 'dead', attempt: 1 }],
        })
        expect(await backend.getJob(ids.dead[1]!)).toMatchObject({ status: 'pending', attempt: 2 })
      })

      it('retries what it can, and fails when a job is refused', async () => {
        const ids = await fill()
        const result = await exyron('jobs', 'retry', ids.pending[0]!, ids.dead[0]!, 'no-such-job', ids.active)

        expect(result.code).toBe(1)
        expect(result.stderr).toBe('error: 3 jobs were not retried\n')
        expect(cells(result.stdout).slice(2)).toEqual([
          ['refused', ids.pending[0], `Job "${ids.pending[0]}" is neither failed nor in dead letter (status: pending)`],
          ['retried', ids.dead[0], 'send-invoice in "emails", was dead on attempt 1'],
          ['refused', 'no-such-job', 'Job "no-such-job" not found'],
          ['refused', ids.active, `Job "${ids.active}" is neither failed nor in dead letter (status: active)`],
          ['Retried 1 of 4 jobs.'],
        ])
        expect(await backend.getJob(ids.dead[0]!)).toMatchObject({ status: 'pending', attempt: 2 })
        expect(await backend.getJob(ids.pending[0]!)).toMatchObject({ status: 'pending', attempt: 1 })
        expect(await backend.getJob(ids.active)).toMatchObject({ status: 'active', attempt: 1 })
      })

      it('reports a refusal in its JSON document and on stderr', async () => {
        const ids = await fill()
        const result = await exyron('jobs', 'retry', ids.completed[0]!, 'no-such-job', '--json')

        expect(result.code).toBe(1)
        expect(result.stderr).toBe('error: 2 jobs were not retried\n')
        expect(JSON.parse(result.stdout)).toEqual({
          store: shown,
          dryRun: false,
          retried: 0,
          refused: 2,
          jobs: [
            { id: ids.completed[0], retried: false, code: 'INVALID_STATE', reason: `Job "${ids.completed[0]}" is neither failed nor in dead letter (status: completed)` },
            { id: 'no-such-job', retried: false, code: 'JOB_NOT_FOUND', reason: 'Job "no-such-job" not found' },
          ],
        })
      })

      it('changes nothing in a dry run, and reports what a real run does', async () => {
        const ids = await fill()
        const before = await everything()

        const text = await exyron('jobs', 'retry', ids.failed, ids.dead[0]!, '--dry-run')
        expect(text).toMatchObject({ code: 0, stderr: '' })
        expect(cells(text.stdout).slice(2)).toEqual([
          ['would retry', ids.failed, 'send-invoice in "emails", was failed on attempt 1'],
          ['would retry', ids.dead[0], 'send-invoice in "emails", was dead on attempt 1'],
          ['Dry run: 2 of 2 jobs would be retried. Nothing was changed.'],
        ])
        const json = await exyron('jobs', 'retry', ids.failed, ids.pending[0]!, '--dry-run', '--json')
        expect(json.code).toBe(1)
        expect(json.stderr).toBe('error: 1 job would not be retried\n')
        expect(JSON.parse(json.stdout)).toMatchObject({ dryRun: true, retried: 1, refused: 1, jobs: [{ id: ids.failed, retried: true }, { id: ids.pending[0], retried: false }] })
        expect(await everything()).toEqual(before)

        const real = JSON.parse((await exyron('jobs', 'retry', ids.failed, ids.pending[0]!, '--json')).stdout)
        expect(real).toMatchObject({ dryRun: false, retried: 1, refused: 1 })
        expect(real.jobs).toEqual(JSON.parse(json.stdout).jobs)
      })

      it('takes a job named twice once', async () => {
        const ids = await fill()
        const result = await exyron('jobs', 'retry', ids.failed, ids.failed, '--json')
        expect(JSON.parse(result.stdout)).toMatchObject({ retried: 1, refused: 0 })
        expect(await backend.getJob(ids.failed)).toMatchObject({ status: 'pending', attempt: 2 })
      })
    })

    describe('dead list', () => {
      it('lists the dead jobs of every queue, newest first', async () => {
        const ids = await fill()
        const result = await exyron('dead', 'list')

        expect(result).toMatchObject({ code: 0, stderr: '' })
        expect(cells(result.stdout)).toEqual([
          ['ID', 'QUEUE', 'NAME', 'ATTEMPTS', 'CREATED', 'STARTED', 'ERROR'],
          [ids.row, 'imports', 'import-row', '1/3', '2026-01-01T12:00:10Z', expect.stringMatching(/Z$/), 'Row failed validation'],
          [ids.dead[1], 'emails', 'send-invoice', '1/3', '2026-01-01T12:00:07Z', expect.stringMatching(/Z$/), 'SMTP 550: mailbox unavailable'],
          [ids.dead[0], 'emails', 'send-invoice', '1/3', '2026-01-01T12:00:06Z', expect.stringMatching(/Z$/), 'SMTP 550: mailbox unavailable'],
          ['Showing 3 of 3 dead jobs.'],
        ])
      })

      it('lists the dead jobs of one queue, up to a limit', async () => {
        const ids = await fill()
        const one = await exyron('dead', 'list', '--queue', 'emails', '--limit', '1')
        expect(cells(one.stdout).slice(1)).toEqual([
          [ids.dead[1], 'emails', 'send-invoice', '1/3', '2026-01-01T12:00:07Z', expect.stringMatching(/Z$/), 'SMTP 550: mailbox unavailable'],
          ['Showing 1 of 2 dead jobs in "emails".'],
        ])
        expect((await exyron('dead', 'list', '--queue', 'reports')).stdout).toBe('No dead jobs in "reports".\n')
      })

      it('prints whole jobs in its JSON document', async () => {
        const ids = await fill()
        const all = await exyron('dead', 'list', '--json')
        expect(all).toMatchObject({ code: 0, stderr: '' })
        expect(JSON.parse(all.stdout)).toEqual({
          store: shown,
          queue: null,
          total: 3,
          limit: 20,
          hasMore: false,
          jobs: await Promise.all([ids.row, ids.dead[1]!, ids.dead[0]!].map(async id => printed(await backend.getJob(id)))),
        })
        const one = JSON.parse((await exyron('dead', 'list', '--queue', 'emails', '--limit', '1', '--json')).stdout)
        expect(one).toMatchObject({ queue: 'emails', total: 2, limit: 1, hasMore: true })
        expect(one.jobs.map((j: Job) => j.id)).toEqual([ids.dead[1]])
      })
    })

    describe('dead replay', () => {
      it('asks how far to go, and touches nothing until it is told', async () => {
        await fill()
        const before = await everything()

        const neither = await exyron('dead', 'replay', '--queue', 'emails')
        expect(neither.code).toBe(2)
        expect(neither.stdout).toBe('')
        expect(neither.stderr).toContain('error: say how many dead jobs to replay: --limit <n> for at most n, or --all for every dead job of the queue\n')
        const both = await exyron('dead', 'replay', '--queue', 'emails', '--limit', '1', '--all')
        expect(both).toMatchObject({ code: 2, stdout: '' })
        expect(both.stderr).toContain('error: --limit and --all cannot be used together\n')
        expect((await exyron('dead', 'replay', '--all')).code).toBe(2)
        expect(await everything()).toEqual(before)
      })

      it('replays the newest dead jobs of a queue up to a limit', async () => {
        const ids = await fill()
        const result = await exyron('dead', 'replay', '--queue', 'emails', '--limit', '1')

        expect(result).toEqual({
          code: 0,
          stdout: `Store: ${shown}\nReplayed 1 dead job of "emails". The queue has 1 dead job left.\n`,
          stderr: '',
        })
        expect(await backend.getJob(ids.dead[1]!)).toMatchObject({ status: 'pending', attempt: 2, error: { message: 'SMTP 550: mailbox unavailable' } })
        expect(await backend.getJob(ids.dead[0]!)).toMatchObject({ status: 'dead', attempt: 1 })
        expect(await backend.getJob(ids.row)).toMatchObject({ status: 'dead' })
      })

      it('replays every dead job of a queue, and of that queue only', async () => {
        const ids = await fill()
        const result = await exyron('dead', 'replay', '--queue', 'emails', '--all', '--json')

        expect(result).toMatchObject({ code: 0, stderr: '' })
        expect(JSON.parse(result.stdout)).toEqual({ store: shown, queue: 'emails', dryRun: false, replayed: 2, remaining: 0, jobs: [ids.dead[1], ids.dead[0]] })
        expect(await total('emails', 'dead')).toBe(0)
        expect(await total('emails', 'pending')).toBe(4)
        expect(await backend.getJob(ids.failed)).toMatchObject({ status: 'failed' })
        expect(await backend.getJob(ids.row)).toMatchObject({ status: 'dead' })

        expect(await exyron('dead', 'replay', '--queue', 'emails', '--all')).toMatchObject({
          code: 0,
          stdout: `Store: ${shown}\nReplayed 0 dead jobs of "emails". The queue has 0 dead jobs left.\n`,
        })
      })

      it('changes nothing in a dry run, and names the jobs a real run replays', async () => {
        const ids = await fill()
        const before = await everything()

        expect(await exyron('dead', 'replay', '--queue', 'emails', '--all', '--dry-run')).toEqual({
          code: 0,
          stdout: `Store: ${shown}\nDry run: 2 dead jobs of "emails" would be replayed. Nothing was changed. The queue has 2 dead jobs.\n`,
          stderr: '',
        })
        const dry = JSON.parse((await exyron('dead', 'replay', '--queue', 'emails', '--limit', '1', '--dry-run', '--json')).stdout)
        expect(dry).toEqual({ store: shown, queue: 'emails', dryRun: true, replayed: 1, remaining: 2, jobs: [ids.dead[1]] })
        expect(await everything()).toEqual(before)

        const real = JSON.parse((await exyron('dead', 'replay', '--queue', 'emails', '--limit', '1', '--json')).stdout)
        expect(real).toEqual({ ...dry, dryRun: false, remaining: 1 })
      })

      it('replays more dead jobs than the library reads at a time', async () => {
        const ids = await deadJobs('imports', 1030)
        const kept = await deadJobs('other', 3)

        const result = await exyron('dead', 'replay', '--queue', 'imports', '--all')
        expect(result).toEqual({
          code: 0,
          stdout: `Store: ${shown}\nReplayed 1030 dead jobs of "imports". The queue has 0 dead jobs left.\n`,
          stderr: '',
        })
        expect(await total('imports', 'dead')).toBe(0)
        expect(await total('imports', 'pending')).toBe(ids.length)
        expect(await total('other', 'dead')).toBe(kept.length)
        expect(await backend.getJob(ids[0]!)).toMatchObject({ status: 'pending', attempt: 2 })
        expect(await backend.getJob(ids.at(-1)!)).toMatchObject({ status: 'pending', attempt: 2 })
      }, LARGE_STORE_TIMEOUT)

      it('stops at a limit beyond what the library reads at a time, in a dry run as in a real one', async () => {
        const ids = await deadJobs('imports', 1030)
        const before = await everything()

        const dry = JSON.parse((await exyron('dead', 'replay', '--queue', 'imports', '--limit', '600', '--dry-run', '--json')).stdout)
        expect(dry).toMatchObject({ dryRun: true, replayed: 600, remaining: 1030 })
        expect(dry.jobs).toEqual(ids.slice(0, 600))
        expect(await everything()).toEqual(before)

        const real = JSON.parse((await exyron('dead', 'replay', '--queue', 'imports', '--limit', '600', '--json')).stdout)
        expect(real).toMatchObject({ dryRun: false, replayed: 600, remaining: 430 })
        expect(real.jobs).toEqual(ids.slice(0, 600))
        expect(await total('imports', 'dead')).toBe(430)
        expect(await total('imports', 'pending')).toBe(600)

        const rest = JSON.parse((await exyron('dead', 'replay', '--queue', 'imports', '--all', '--json')).stdout)
        expect(rest).toMatchObject({ replayed: 430, remaining: 0 })
        expect(rest.jobs).toEqual(ids.slice(600))
      }, LARGE_STORE_TIMEOUT)
    })

    describe('the store', () => {
      it('comes from EXYRON_STORE when no option names one, and the option wins', async () => {
        await fill()
        const fromEnv = await cli(['queues', '--json', ...area.options], { EXYRON_STORE: area.store })
        expect(fromEnv).toMatchObject({ code: 0, stderr: '' })
        expect(JSON.parse(fromEnv.stdout).queues.map((queue: { name: string }) => queue.name)).toEqual(['emails', 'imports', 'reports'])

        const overridden = await cli(['queues', '--json', '--store', area.store, ...area.options], { EXYRON_STORE: '/nonexistent/queue.db' })
        expect(JSON.parse(overridden.stdout)).toEqual(JSON.parse(fromEnv.stdout))
      })

      it('is printed with its password hidden', async () => {
        await fill()
        const password = /^[a-z]+:\/\//.test(area.store) ? new URL(area.store).password : ''
        if (password) {
          expect(shown).toContain(':***@')
          expect(shown).not.toContain(`:${password}@`)
        }

        // Wherever a command prints the store, it prints the form with the password hidden
        for (const args of [['queues', '--json'], ['jobs', 'retry', 'no-such-job'], ['dead', 'replay', '--queue', 'emails', '--all', '--dry-run']]) {
          const result = await exyron(...args)
          expect(result.stdout).toContain(shown)
          if (password) expect(result.stdout + result.stderr).not.toContain(`:${password}@`)
        }
      })
    })
  })
}

describe('a command line that is wrong', () => {
  const usage = async (...args: string[]) => {
    const result = await cli(args, { EXYRON_STORE: '/nonexistent/queue.db' })
    expect(result.stdout, args.join(' ')).toBe('')
    expect(result.code, args.join(' ')).toBe(2)
    return result.stderr
  }

  it('exits with 2 and says what is wrong', async () => {
    expect(await usage('jobs', 'list')).toContain("error: required option '--queue <name>' not specified")
    expect(await usage('jobs', 'list', '--queue', 'q', '--status', 'done')).toContain('Allowed choices are pending, scheduled, active, completed, failed, dead.')
    expect(await usage('jobs', 'list', '--queue', 'q', '--limit', '0')).toContain('Give a whole number, 1 or more.')
    expect(await usage('jobs', 'list', '--queue', 'q', '--limit', 'ten')).toContain("option '--limit <n>' argument 'ten' is invalid")
    expect(await usage('jobs', 'list', '--queue', 'q', '--offset', '-1')).toContain('error:')
    expect(await usage('jobs', 'list', '--queue', 'q', '--offset', '1.5')).toContain('Give a whole number, 0 or more.')
    expect(await usage('jobs', 'show')).toContain("error: missing required argument 'id'")
    expect(await usage('jobs', 'show', 'a', 'b')).toContain('error: too many arguments')
    expect(await usage('jobs', 'retry')).toContain("error: missing required argument 'id'")
    expect(await usage('dead', 'list', '--limit', '0')).toContain('Give a whole number, 1 or more.')
    expect(await usage('dead', 'replay', '--all')).toContain("error: required option '--queue <name>' not specified")
    expect(await usage('dead', 'replay', '--queue', 'q', '--limit', '0')).toContain('Give a whole number, 1 or more.')
    expect(await usage('queues', '--no-such-option')).toContain("error: unknown option '--no-such-option'")
    expect(await usage('queues', 'extra')).toContain('error: too many arguments')
    expect(await usage('no-such-command')).toContain("error: unknown command 'no-such-command'")
  })

  it.each([
    [['queues', '--stroe=rediss:/app:example-secret@host'], "unknown option '--stroe'"],
    [['queues', '--stroe=redis://host?password=example-secret'], "unknown option '--stroe'"],
    [['queues', '--stroe=redis://app:example-secret@host'], "unknown option '--stroe'"],
    [['redis://app:example-secret@host'], "unknown command '***'"],
    [["redis://app:'example-secret'@host"], "unknown command '***'"],
    [['queues', '--nosuch'], "unknown option '--nosuch'"],
    [['jobs', 'list', '--queue', 'work', '--limit', "bad'example-secret"], "option '--limit <n>' argument '***' is invalid. Give a whole number, 1 or more."],
  ] as const)('prints only plain parser arguments for %j', async (args, message) => {
    const result = await cli([...args])
    expect(result).toEqual({ code: 2, stdout: '', stderr: `error: ${message}\n(add --help to see how the command is used)\n` })
  })

  it.each(['redis', 'rediss', 'postgres', 'postgresql'])('rejects a malformed %s store without printing its credentials', async scheme => {
    const result = await cli(['queues', '--store', `${scheme}:/app:example-secret@host`])
    expect(result).toMatchObject({ code: 2, stdout: '' })
    expect(result.stderr).toContain(`the store URL ${scheme}://*** cannot be read`)
    expect(result.stderr).not.toContain('example-secret')
  })

  it('points to the help of the command', async () => {
    expect(await usage('jobs', 'list')).toMatch(/\n\(add --help to see how the command is used\)\n$/)
  })

  it('checks the command line before it connects', async () => {
    // The store does not exist: a usage error is still what is reported
    expect(await usage('dead', 'replay', '--queue', 'q')).toContain('error: say how many dead jobs to replay')
    expect(await usage('queues', '--prefix', 'shop')).toContain('error: --prefix is a Redis key prefix; this store is not Redis')
  })

  it('asks for a store when none is named', async () => {
    for (const args of [['queues'], ['jobs', 'list', '--queue', 'q'], ['jobs', 'show', 'a'], ['jobs', 'retry', 'a'], ['dead', 'list'], ['dead', 'replay', '--queue', 'q', '--all']]) {
      const result = await cli(args, {})
      expect(result, args.join(' ')).toMatchObject({ code: 2, stdout: '' })
      expect(result.stderr).toContain('error: no store named: pass --store <url-or-file> or set EXYRON_STORE')
    }
  })

  it('refuses a store of an unknown kind', async () => {
    const result = await cli(['queues', '--store', 'mysql://app:hunter2@db.example.com/app'], {})
    expect(result).toMatchObject({ code: 2, stdout: '' })
    expect(result.stderr.split('\n')[0]).toBe('error: unknown kind of store: use a redis://, rediss://, postgres:// or postgresql:// URL, or a SQLite file')
    expect(result.stderr).not.toContain('hunter2')
  })

  it('prints the usage and exits with 2 when no command is given', async () => {
    const none = await cli([], {})
    expect(none).toMatchObject({ code: 2, stdout: '' })
    expect(none.stderr).toContain('Usage: exyron [options] [command]')
    expect((await cli(['jobs'], {})).code).toBe(2)
  })
})

describe('help', () => {
  it('goes to stdout with exit code 0', async () => {
    const help = await cli(['--help'], {})
    expect(help).toMatchObject({ code: 0, stderr: '' })
    for (const command of ['queues', 'jobs', 'dead', 'migrate', 'audit']) expect(help.stdout).toMatch(new RegExp(`^  ${command}\\b`, 'm'))
    expect(help.stdout).not.toMatch(/^ {2}replay\b/m)
  })

  it('describes every command and its options', async () => {
    const options = { store: '--store <url-or-file>', prefix: '--prefix <prefix>', json: '--json', verbose: '--verbose' }
    const commands: Array<[string[], string[]]> = [
      [['queues'], []],
      [['jobs', 'list'], ['--queue <name>', '--status <state>', '--limit <n>', '--offset <n>']],
      [['jobs', 'show'], ['<id>']],
      [['jobs', 'retry'], ['<id...>', '--dry-run']],
      [['dead', 'list'], ['--queue <name>', '--limit <n>']],
      [['dead', 'replay'], ['--queue <name>', '--limit <n>', '--all', '--dry-run']],
    ]
    for (const [command, own] of commands) {
      const help = await cli([...command, '--help'], {})
      expect(help, command.join(' ')).toMatchObject({ code: 0, stderr: '' })
      for (const text of [...Object.values(options), ...own]) expect(help.stdout, command.join(' ')).toContain(text)
      expect(help.stdout.includes('--dry-run'), command.join(' ')).toBe(own.includes('--dry-run'))
    }
    expect((await cli(['jobs', 'list', '--help'], {})).stdout).toContain('$EXYRON_STORE')
  })

  it('prints the version', async () => {
    expect(await cli(['--version'], {})).toEqual({ code: 0, stdout: '0.1.0\n', stderr: '' })
  })
})

describe('a store that cannot be reached', () => {
  // Port 1 of this machine: nothing listens there, so the connection is refused at once
  const unreachable = {
    Redis: 'redis://app:hunter2-s3cret@127.0.0.1:1/2',
    Postgres: 'postgres://app:hunter2-s3cret@127.0.0.1:1/shop',
    'Postgres, with reserved characters in the password': 'postgres://app:p%40ss%2Fhunter2@127.0.0.1:1/shop',
  }

  for (const [name, store] of Object.entries(unreachable)) {
    const kind = store.split(':')[0]!

    it(`fails with exit code 1 and the password hidden (${name})`, async () => {
      for (const extra of [[], ['--json'], ['--verbose']]) {
        const result = await cli(['queues', '--store', store, ...extra], {})
        expect(result.code).toBe(1)
        expect(result.stdout).toBe('')
        expect(result.stderr).toContain(`error: cannot connect to ${kind}://app:***@127.0.0.1:1/`)
        for (const secret of ['hunter2', 'p%40ss', 'p@ss']) expect(result.stderr).not.toContain(secret)
        expect(result.stderr.split('\n').length > 3).toBe(extra.includes('--verbose'))
      }
    })
  }

  it('prints a stack only when asked', async () => {
    const quiet = await cli(['jobs', 'show', 'a', '--store', unreachable.Redis], {})
    expect(quiet.stderr).toMatch(/^error: cannot connect to .*\n$/)
    expect(quiet.stderr).not.toMatch(/\n\s+at /)
    const verbose = await cli(['jobs', 'show', 'a', '--store', unreachable.Redis, '--verbose'], {})
    expect(verbose.stderr).toMatch(/^error: cannot connect to .*\n/)
    expect(verbose.stderr).toMatch(/\n\s+at /)
    expect(verbose.stderr).toContain('caused by: ')
  })

  it('fails for a SQLite file that does not exist, and does not create it', async () => {
    const result = await cli(['queues', '--store', '/nonexistent/queue.db'], {})
    expect(result).toEqual({ code: 1, stdout: '', stderr: 'error: no SQLite file at /nonexistent/queue.db\n' })
  })
})

it('connects and displays the same canonical Redis address with its password hidden', async () => {
  const connect = vi.spyOn(redisBackend.RedisBackendAdapter.prototype, 'connect').mockResolvedValue(undefined)
  const list = vi.spyOn(redisBackend.RedisBackendAdapter.prototype, 'listQueues').mockResolvedValue([])
  const plugin = vi.spyOn(redisBackend, 'redis')
  try {
    const result = await cli(['queues', '--json', '--store', 'REDIS://%61pp:p%40ss%2fword@redis.example.com:06380/2'])
    expect(result).toMatchObject({ code: 0, stderr: '' })
    const location = 'redis://app:p%40ss%2Fword@redis.example.com:6380/2'
    expect(plugin).toHaveBeenCalledWith({ url: location, skipSchemaSetup: true })
    expect(JSON.parse(result.stdout).store).toBe(location.replace('p%40ss%2Fword', '***'))
    expect(result.stdout).not.toContain('p%40ss')
  } finally {
    plugin.mockRestore()
    list.mockRestore()
    connect.mockRestore()
  }
})

it('shows only the scheme for an unreadable Redis URL', async () => {
  const result = await cli(['queues', '--store', 'rediss://private-user:private-password@[broken', '--verbose'])
  expect(result).toMatchObject({ code: 2, stdout: '' })
  expect(result.stderr).toContain('rediss://***')
  expect(result.stderr).not.toContain('private-user')
  expect(result.stderr).not.toContain('private-password')
})

describe('replay reporting on SQLite', () => {
  let area: TestStore
  let q: Exyron
  let backend: BackendAdapter
  let newest: string
  let oldest: string

  beforeEach(async () => {
    area = await KINDS.find(kind => kind.name === 'SQLite')!.open()
    q = new Exyron()
    q.use(area.plugin())
    await q.start()
    backend = q.getExposed('backend') as unknown as BackendAdapter
    oldest = await backend.enqueue({ ...createJob('work', {}), createdAt: new Date(1) })
    newest = await backend.enqueue({ ...createJob('work', {}), createdAt: new Date(2) })
    for (const id of [oldest, newest]) await backend.nack(id, { deadLetter: true, fromStatuses: ['pending'] })
  })

  afterEach(async () => {
    vi.restoreAllMocks()
    await q.stop({ timeout: 0 })
    await area.remove()
  })

  const replay = (...extra: string[]) => cli(['dead', 'replay', '--queue', 'work', '--all', '--store', area.store, ...extra])

  it('prints each retry storage error stack while keeping the JSON results', async () => {
    vi.spyOn(SQLiteBackendAdapter.prototype, 'nack')
      .mockRejectedValueOnce(new Error('first write failed'))
      .mockRejectedValueOnce(new Error('second write failed', { cause: new Error('disk I/O error') }))

    const result = await cli(['jobs', 'retry', oldest, newest, 'missing', '--store', area.store, '--json', '--verbose'])
    expect(result.code).toBe(1)
    expect(JSON.parse(result.stdout)).toMatchObject({
      retried: 0,
      refused: 3,
      jobs: [
        { id: oldest, retried: false, reason: 'first write failed' },
        { id: newest, retried: false, reason: 'second write failed' },
        { id: 'missing', retried: false, code: 'JOB_NOT_FOUND' },
      ],
    })
    expect(result.stderr).toMatch(/Error: first write failed\n\s+at .*commands\.test\.ts/)
    expect(result.stderr).toMatch(/Error: second write failed\n\s+at .*commands\.test\.ts/)
    expect(result.stderr).toContain('caused by: Error: disk I/O error')
  })

  it.each([false, true])('reports progress after a replay fails (JSON: %s)', async json => {
    const nack = SQLiteBackendAdapter.prototype.nack
    vi.spyOn(SQLiteBackendAdapter.prototype, 'nack').mockImplementation(async function (this: SQLiteBackendAdapter, id, opts) {
      if (id === oldest) throw new Error('store write failed')
      return nack.call(this, id, opts)
    })

    const result = await replay(...(json ? ['--json'] : []))
    expect(result).toMatchObject({ code: 1, stderr: 'error: store write failed\n' })
    if (json) {
      expect(JSON.parse(result.stdout)).toMatchObject({ replayed: 1, jobs: [newest], remaining: null, error: 'store write failed' })
    } else {
      expect(result.stdout).toContain('Replayed 1 dead job of "work".')
    }
    expect(await backend.getJob(newest)).toMatchObject({ status: 'pending' })
    expect(await backend.getJob(oldest)).toMatchObject({ status: 'dead' })
  })

  it('prints the stack of the storage error and of its causes when asked to', async () => {
    const nack = SQLiteBackendAdapter.prototype.nack
    vi.spyOn(SQLiteBackendAdapter.prototype, 'nack').mockImplementation(async function (this: SQLiteBackendAdapter, id, opts) {
      if (id === oldest) throw new Error('store write failed', { cause: new Error('disk I/O error') })
      return nack.call(this, id, opts)
    })

    const result = await replay('--json', '--verbose')
    expect(result.code).toBe(1)
    expect(JSON.parse(result.stdout)).toMatchObject({ replayed: 1, jobs: [newest], remaining: null, error: 'store write failed' })
    const [first, ...stack] = result.stderr.split('\n')
    expect(first).toBe('error: store write failed')
    // The storage error was thrown in this file; the error the tool raises after its report was not
    const causes = stack.join('\n').split('caused by: ').slice(1)
    expect(causes.map(cause => cause.split('\n')[0])).toEqual(['Error: store write failed', 'Error: disk I/O error'])
    expect(causes[0]).toMatch(/\n\s+at .*commands\.test\.ts/)
  })

  it.each([false, true])('reports success when only the final count fails (JSON: %s)', async json => {
    vi.spyOn(SQLiteBackendAdapter.prototype, 'countJobs').mockRejectedValueOnce(new Error('count query failed'))

    const result = await replay(...(json ? ['--json'] : []))
    expect(result).toMatchObject({ code: 0, stderr: 'warning: could not count remaining dead jobs: count query failed\n' })
    if (json) {
      expect(JSON.parse(result.stdout)).toMatchObject({ replayed: 2, jobs: [newest, oldest], remaining: null })
    } else {
      expect(result.stdout).toContain('Replayed 2 dead jobs of "work". The remaining count is unavailable.')
    }
    expect(await backend.getJob(newest)).toMatchObject({ status: 'pending' })
    expect(await backend.getJob(oldest)).toMatchObject({ status: 'pending' })
  })
})

const POSTGRES = KINDS.find(kind => kind.name === 'Postgres')!

it.skipIf(POSTGRES.skip)('hides the password in the stack of a storage error that names the store', async () => {
  const { PostgresBackendAdapter } = await import('@exyron/backend-postgres')
  const area = await POSTGRES.open()
  const q = new Exyron()
  q.use(area.plugin())
  await q.start()
  try {
    const backend = q.getExposed('backend') as unknown as BackendAdapter
    await backend.nack(await backend.enqueue(createJob('work', {})), { deadLetter: true, fromStatuses: ['pending'] })
    // A server that asks for no password takes any, and one that asks for one is named with it
    const url = new URL(area.store)
    if (!url.password) url.password = 'hunter2-s3cret'
    const store = url.toString()
    vi.spyOn(PostgresBackendAdapter.prototype, 'nack').mockRejectedValue(new Error(`lost the connection to ${store}`))

    const result = await cli(['dead', 'replay', '--queue', 'work', '--all', '--verbose', '--store', store])
    expect(result.code).toBe(1)
    expect(result.stdout).toContain('Replayed 0 dead jobs of "work". The remaining count is unavailable.')
    expect(result.stderr).toMatch(/^error: lost the connection to postgres(ql)?:\/\/[^:@/]*:\*\*\*@/)
    expect(result.stderr).toMatch(/caused by: Error: lost the connection to postgres(ql)?:\/\/[^:@/]*:\*\*\*@/)
    expect(result.stdout + result.stderr).not.toContain(`:${url.password}@`)
  } finally {
    vi.restoreAllMocks()
    await q.stop({ timeout: 0 })
    await area.remove()
  }
})
