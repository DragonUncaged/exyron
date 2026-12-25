import { execFile } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { existsSync, mkdtempSync, rmSync, symlinkSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest'
import { Exyron, createJob } from '@exyron/core'
import type { BackendAdapter } from '@exyron/core'
import { KINDS, redisClient } from './support/stores.js'
import type { TestStore } from './support/stores.js'

const BINARY = fileURLToPath(new URL('../dist/index.js', import.meta.url))
const PROBE = fileURLToPath(new URL('./support/probe.mjs', import.meta.url))

/** A process that has not ended by then is stuck */
const LIMIT = 20_000

interface Ended {
  code: number | null
  stdout: string
  stderr: string
}

/** Run a script of the built tool as a process of its own. */
function node(script: string, args: string[], env: NodeJS.ProcessEnv = {}): Promise<Ended> {
  const { EXYRON_STORE: _unset, ...inherited } = process.env
  return new Promise(resolve => {
    execFile(process.execPath, [script, ...args], { env: { ...inherited, ...env }, timeout: LIMIT, maxBuffer: 64 * 1024 * 1024 }, (error, stdout, stderr) => {
      const code = error ? (typeof error.code === 'number' ? error.code : null) : 0
      resolve({ code, stdout, stderr })
    })
  })
}

const exyron = (args: string[], env?: NodeJS.ProcessEnv) => node(BINARY, args, env)

/** What the probe reports once the tool has returned and the process ended by itself. */
async function probe(args: string[]): Promise<{ exitCode: number; drivers: string[] }> {
  const ended = await node(PROBE, args)
  expect(ended.code, `the process must end by itself: ${ended.stderr}`).toBe(0)
  const report = ended.stderr.split('\n').find(line => line.startsWith('probe '))
  return JSON.parse(report!.slice('probe '.length))
}

beforeAll(() => {
  expect(existsSync(BINARY), 'build the package before testing it: pnpm build').toBe(true)
})

const DRIVERS = { SQLite: 'better-sqlite3', Redis: 'ioredis', Postgres: 'pg' }

for (const kind of KINDS) {
  describe.skipIf(kind.skip)(`${kind.name}: the built tool`, () => {
    let area: TestStore
    let q: Exyron
    let on: string[]

    beforeEach(async () => {
      area = await kind.open()
      q = new Exyron()
      q.use(area.plugin())
      await q.start()
      const backend = q.getExposed('backend') as unknown as BackendAdapter
      await backend.enqueueBulk(Array.from({ length: 1500 }, (_, i) => createJob('work', { i, note: 'x'.repeat(40) })))
      const [held] = await backend.dequeue('work', 1)
      await backend.nack(held!.id, { deadLetter: true, reason: 'gave up', completionToken: held!.completionToken })
      on = ['--store', area.store, ...area.options]
    }, 60_000)

    afterEach(async () => {
      await q.stop({ timeout: 0 })
      await area.remove()
    })

    it('prints one JSON document on stdout and nothing on stderr', async () => {
      const ended = await exyron(['queues', '--json', ...on])
      expect(ended).toMatchObject({ code: 0, stderr: '' })
      expect(JSON.parse(ended.stdout).queues).toMatchObject([{ name: 'work', counts: { pending: 1499, dead: 1 } }])
    }, 60_000)

    it('prints text on stdout', async () => {
      const ended = await exyron(['queues', ...on])
      expect(ended).toMatchObject({ code: 0, stderr: '' })
      expect(ended.stdout).toMatch(/^QUEUE +PENDING .*\nwork +1499 /)
    }, 60_000)

    it('hands over a long document whole before it ends', async () => {
      const ended = await exyron(['jobs', 'list', '--queue', 'work', '--limit', '1500', '--json', ...on])
      expect(ended).toMatchObject({ code: 0, stderr: '' })
      expect(ended.stdout.length).toBeGreaterThan(256 * 1024)
      expect(JSON.parse(ended.stdout).jobs).toHaveLength(1500)
    }, 60_000)

    it('exits with 1 when the operation fails, with the reason on stderr only', async () => {
      expect(await exyron(['jobs', 'show', 'no-such-job', ...on])).toEqual({ code: 1, stdout: '', stderr: 'error: no job with the id "no-such-job"\n' })
      const refused = await exyron(['jobs', 'retry', 'no-such-job', '--json', ...on])
      expect(refused).toMatchObject({ code: 1, stderr: 'error: 1 job was not retried\n' })
      expect(JSON.parse(refused.stdout)).toMatchObject({ retried: 0, refused: 1 })
    }, 60_000)

    it('names both versions in one line when the store holds another major version of the format', async () => {
      await area.setFormat(2, 3)
      const reason = 'The store holds format 2.3, and this version of Exyron uses format 1.0'
      for (const args of [['queues'], ['queues', '--json'], ['dead', 'replay', '--queue', 'work', '--all']]) {
        const ended = await exyron([...args, ...on])
        expect(ended).toMatchObject({ code: 1, stdout: '' })
        expect(ended.stderr).toMatch(/^error: cannot connect to [^\n]+\n$/)
        expect(ended.stderr.endsWith(`: ${reason}\n`), ended.stderr).toBe(true)
      }
      await area.setFormat(1, 0)
      expect(JSON.parse((await exyron(['queues', '--json', ...on])).stdout).queues).toMatchObject([{ counts: { pending: 1499, dead: 1 } }])
    }, 60_000)

    it('exits with 2 when the command line is wrong', async () => {
      const ended = await exyron(['dead', 'replay', '--queue', 'work', ...on])
      expect(ended).toMatchObject({ code: 2, stdout: '' })
      expect(ended.stderr).toContain('error: say how many dead jobs to replay')
    }, 60_000)

    it('changes data through the same process and reports it', async () => {
      const dry = await exyron(['dead', 'replay', '--queue', 'work', '--all', '--dry-run', '--json', ...on])
      expect(JSON.parse(dry.stdout)).toMatchObject({ dryRun: true, replayed: 1, remaining: 1 })
      const real = await exyron(['dead', 'replay', '--queue', 'work', '--all', '--json', ...on])
      expect(JSON.parse(real.stdout)).toMatchObject({ dryRun: false, replayed: 1, remaining: 0 })
      expect(JSON.parse(real.stdout).jobs).toEqual(JSON.parse(dry.stdout).jobs)
    }, 60_000)

    it('reads the store from the environment', async () => {
      const ended = await exyron(['queues', '--json', ...area.options], { EXYRON_STORE: area.store })
      expect(ended).toMatchObject({ code: 0, stderr: '' })
      expect(JSON.parse(ended.stdout).queues).toHaveLength(1)
    }, 60_000)

    it('closes its connection: the process ends without being told to', async () => {
      for (const args of [['queues'], ['jobs', 'list', '--queue', 'work', '--json'], ['jobs', 'show', 'no-such-job'], ['dead', 'replay', '--queue', 'work', '--all']]) {
        const report = await probe([...args, ...on])
        expect(report.exitCode, args.join(' ')).toBe(args[1] === 'show' ? 1 : 0)
      }
    }, 60_000)

    it('loads the storage package of this kind of store and no other', async () => {
      expect((await probe(['queues', ...on])).drivers).toEqual([DRIVERS[kind.name]])
    }, 60_000)
  })
}

describe('the built tool', () => {
  it.each([
    ['backslash', 'redis://app:example-secret\\suffix@host'],
    ['line break', 'redis://app:example-\nsecret@host'],
    ['tab', 'redis://app:example-\tsecret@host'],
    ['space', 'redis://app:example-secret @host'],
    ['query password', 'redis://host?password=example-secret'],
    ['query port', 'redis://host?port=6380'],
    ['fragment', 'redis://host#example-secret'],
    ['encoded colon in username', 'redis://app%3Aexample-secret@host'],
    ['empty host', 'redis:///2'],
    ['noninteger database', 'redis://host/1.5'],
    ['a path that would normalize to a database number', 'redis://host/other/../2'],
  ])('rejects a Redis address containing %s without printing it', async (_case, store) => {
    expect(await exyron(['queues', '--store', store, '--verbose', '--json'])).toEqual({
      code: 2,
      stdout: '',
      stderr: 'error: the store URL redis://*** cannot be read: check its host, port and percent-encoding\n(add --help to see how the command is used)\n',
    })
  })

  it.skipIf(!process.env['REDIS_URL'])('connects with a percent-encoded Redis password and hides it in JSON', async () => {
    const prefix = `cli-${randomUUID()}`
    const user = `user-${randomUUID()}`
    const password = `p@ss/w:rd %${randomUUID()}`
    const encoded = encodeURIComponent(password)
    const admin = redisClient()
    try {
      // A user of its own, who may touch only the keys of this test
      await admin.call('ACL', 'SETUSER', user, 'on', `>${password}`, `~${prefix}:*`, `&${prefix}:*`, '+@all')
      const url = new URL(process.env['REDIS_URL']!)
      const address = (secret: string) => `${url.protocol}//${user}:${secret}@${url.host}${url.pathname}`
      const ended = await exyron(['queues', '--json', '--prefix', prefix, '--store', address(encoded)])
      expect(ended).toMatchObject({ code: 0, stderr: '' })
      expect(JSON.parse(ended.stdout).store).toBe(address('***'))
      for (const secret of [password, encoded]) expect(ended.stdout).not.toContain(secret)

      const refused = await exyron(['queues', '--prefix', prefix, '--store', address('wrong')])
      expect(refused).toMatchObject({ code: 1, stdout: '' })
    } finally {
      await admin.call('ACL', 'DELUSER', user)
      const keys = await admin.keys(`${prefix}*`)
      if (keys.length > 0) await admin.del(...keys)
      await admin.quit()
    }
  })

  it.skipIf(!process.env['REDIS_URL'])('leaves no key behind in an empty Redis, such as under a mistyped prefix', async () => {
    const prefix = `cli-${randomUUID()}`
    const on = ['--store', process.env['REDIS_URL']!, '--prefix', prefix]
    const admin = redisClient()
    try {
      for (const [args, code] of [
        [['queues'], 0],
        [['jobs', 'list', '--queue', 'work'], 0],
        [['jobs', 'show', 'no-such-job'], 1],
        [['jobs', 'retry', 'no-such-job'], 1],
        [['dead', 'list'], 0],
        [['dead', 'replay', '--queue', 'work', '--all'], 0],
      ] as const) {
        const ended = await exyron([...args, ...on])
        expect(ended, args.join(' ')).toMatchObject({ code })
        expect(ended.stderr).not.toContain('cannot connect')
        expect(await admin.keys(`*${prefix}*`), args.join(' ')).toEqual([])
      }
    } finally {
      await admin.quit()
    }
  })

  it('loads no storage package to print its help or to refuse a command line', async () => {
    expect(await probe(['--help'])).toEqual({ exitCode: 0, drivers: [] })
    expect(await probe(['jobs', 'list', '--store', 'redis://127.0.0.1:1'])).toEqual({ exitCode: 2, drivers: [] })
    expect(await probe(['dead', 'replay', '--queue', 'work', '--store', 'postgres://127.0.0.1:1/app'])).toEqual({ exitCode: 2, drivers: [] })
  })

  it('loads only the storage package a store needs, also when the store cannot be reached', async () => {
    expect(await probe(['queues', '--store', 'redis://127.0.0.1:1'])).toEqual({ exitCode: 1, drivers: ['ioredis'] })
    expect(await probe(['queues', '--store', 'postgres://127.0.0.1:1/app'])).toEqual({ exitCode: 1, drivers: ['pg'] })
  })

  it('prints help on stdout and exits with 0', async () => {
    const ended = await exyron(['--help'])
    expect(ended).toMatchObject({ code: 0, stderr: '' })
    expect(ended.stdout).toContain('Usage: exyron [options] [command]')
    expect((await exyron(['--version'])).stdout).toBe('0.1.0\n')
  })

  it('exits with 2 for a wrong command line and 1 for a store it cannot reach', async () => {
    expect((await exyron(['queues'])).code).toBe(2)
    expect((await exyron(['no-such-command'])).code).toBe(2)
    expect((await exyron([])).code).toBe(2)
    expect(await exyron(['queues', '--store', '/nonexistent/queue.db'])).toEqual({ code: 1, stdout: '', stderr: 'error: no SQLite file at /nonexistent/queue.db\n' })
  })

  it('hides the password and ends at once when a store cannot be reached', async () => {
    const started = Date.now()
    for (const store of ['redis://app:hunter2-s3cret@127.0.0.1:1/2', 'postgres://app:hunter2-s3cret@127.0.0.1:1/shop']) {
      for (const extra of [[], ['--json'], ['--verbose']]) {
        const ended = await exyron(['queues', '--store', store, ...extra])
        expect(ended).toMatchObject({ code: 1, stdout: '' })
        expect(ended.stderr).toContain(`error: cannot connect to ${store.replace('hunter2-s3cret', '***')}`)
        expect(ended.stderr).not.toContain('hunter2')
      }
    }
    expect(Date.now() - started).toBeLessThan(LIMIT)
  })

  it('still runs the commands that only describe their steps', async () => {
    const migrate = await exyron(['migrate', '--from', 'sqlite:///tmp/a.db', '--to', 'redis://localhost:6380'])
    expect(migrate).toMatchObject({ code: 0, stderr: '' })
    expect(migrate.stdout).toContain('[stub] Migration not yet implemented')
    const verify = await exyron(['audit', 'verify', '--store', '/var/log/audit.db'])
    expect(verify).toMatchObject({ code: 0, stderr: '' })
    expect(verify.stdout).toContain('Verifying hash chain integrity for store: /var/log/audit.db')
  })

  it('runs when it is started through a link, as an installed command is', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'exyron-cli-bin-'))
    try {
      const link = join(directory, 'exyron')
      symlinkSync(BINARY, link)
      expect(await node(link, ['--version'])).toEqual({ code: 0, stdout: '0.1.0\n', stderr: '' })
    } finally {
      rmSync(directory, { recursive: true, force: true })
    }
  })
})
