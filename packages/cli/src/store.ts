import { existsSync } from 'node:fs'
import { Exyron, errorMessage } from '@exyron/core'
import type { BackendAdapter, ExyronPlugin } from '@exyron/core'
import { CliError, UsageError } from './errors.js'

export type StoreKind = 'redis' | 'postgres' | 'sqlite'

/** The environment variable read when `--store` is not given, so a password stays off the command line. */
export const STORE_VARIABLE = 'EXYRON_STORE'

/** How long connecting may take before the tool gives up */
const CONNECT_LIMIT = 10_000

const HIDDEN = '***'

export interface StoreTarget {
  kind: StoreKind
  /** What the storage package connects with: a URL, or the path of a SQLite file */
  location: string
  /** The same with the password hidden, for anything the tool prints */
  shown: string
  /** Redis key prefix, when one was given */
  prefix?: string
  /** The password as written in the URL and as decoded: never printed */
  secrets: string[]
}

export interface StoreOptions {
  store?: string
  prefix?: string
}

/** Work out which store a command is to use, from `--store` or the environment. */
export function resolveStore(opts: StoreOptions, env: NodeJS.ProcessEnv): StoreTarget {
  const supplied = opts.store ?? env[STORE_VARIABLE] ?? ''
  const value = supplied.trim()
  if (!value) {
    throw new UsageError(
      `no store named: pass --store <url-or-file> or set ${STORE_VARIABLE} to a Redis URL, a Postgres URL or a SQLite file`,
    )
  }
  const target = parseStore(/^rediss?:/i.test(value) ? supplied : value)
  if (opts.prefix !== undefined) {
    if (target.kind !== 'redis') throw new UsageError('--prefix is a Redis key prefix; this store is not Redis')
    if (!opts.prefix) throw new UsageError('--prefix must not be empty')
    target.prefix = opts.prefix
  }
  return target
}

export function parseStore(value: string): StoreTarget {
  if (/^rediss?:/i.test(value.trimStart())) return parseRedisStore(value)
  const scheme = /^postgres(?:ql)?:/i.exec(value)?.[0]
  if (scheme) {
    if (!value.startsWith('//', scheme.length)) throw unreadableStore(value)
    return { kind: 'postgres', location: value, ...hidePassword(value) }
  }

  let path = value
  if (/^sqlite:/i.test(value)) {
    path = value.slice('sqlite:'.length)
    if (path.startsWith('//')) path = path.slice(2)
  } else if (/^[a-z][a-z0-9+.-]*:\/\//i.test(value)) {
    // Never echo the value: it may be a URL with a password in it
    throw new UsageError('unknown kind of store: use a redis://, rediss://, postgres:// or postgresql:// URL, or a SQLite file')
  }
  if (!path || path === ':memory:') throw new UsageError('a SQLite store is a file: name its path')
  return { kind: 'sqlite', location: path, shown: `sqlite:${path}`, secrets: [] }
}

function unreadableStore(value: string): UsageError {
  const scheme = /^(rediss?|postgres(?:ql)?):/i.exec(value.trimStart())?.[1]?.toLowerCase()
  const address = scheme ? ` ${scheme}://${HIDDEN}` : ''
  return new UsageError(`the store URL${address} cannot be read: check its host, port and percent-encoding`)
}

/** The URL as it may be printed, and the texts that were taken out of it. */
export function hidePassword(value: string): Pick<StoreTarget, 'shown' | 'secrets'> {
  let url: URL
  try {
    url = new URL(value)
  } catch {
    throw unreadableStore(value)
  }
  const secrets = new Set<string>()
  const hide = (secret: string) => {
    if (!secret) return
    secrets.add(secret)
    try {
      secrets.add(decodeURIComponent(secret))
    } catch {
      // Not percent-encoded after all
    }
  }
  if (url.password) {
    hide(url.password)
    url.password = HIDDEN
  }
  for (const name of [...url.searchParams.keys()]) {
    if (!/pass/i.test(name)) continue
    for (const secret of url.searchParams.getAll(name)) hide(secret)
    url.searchParams.set(name, HIDDEN)
  }
  return { shown: url.toString(), secrets: [...secrets] }
}

function parseRedisStore(value: string): StoreTarget {
  try {
    if (!/^rediss?:\/\/[^/]+(?:\/\d*)?$/i.test(value) || /[\\\s\p{Cc}?#]/u.test(value)) throw unreadableStore(value)
    const url = new URL(value)
    if (!/^(?:[a-z\d._-]+|\[[a-f\d:.]+\])$/i.test(url.hostname)) {
      throw unreadableStore(value)
    }
    const username = decodeURIComponent(url.username)
    if (username.includes(':')) throw unreadableStore(value)
    const password = decodeURIComponent(url.password)
    const encodedPassword = encodeURIComponent(password)
    const endpoint = `${url.hostname.toLowerCase()}${url.port ? `:${url.port}` : ''}${url.pathname}`
    const address = (secret: string) => {
      const auth = password ? `${encodeURIComponent(username)}:${secret}` : encodeURIComponent(username)
      return `${url.protocol}//${auth ? `${auth}@` : ''}${endpoint}`
    }
    return {
      kind: 'redis',
      location: address(encodedPassword),
      shown: address(HIDDEN),
      secrets: password ? [...new Set([password, encodedPassword])] : [],
    }
  } catch {
    throw unreadableStore(value)
  }
}

/**
 * Take the password out of a text that came from elsewhere, such as the message of a
 * driver's error. The tool itself only ever prints `shown`; this covers a text that
 * repeats the URL or its password part.
 */
export function withoutSecrets(text: string, target: Pick<StoreTarget, 'location' | 'shown' | 'secrets'>): string {
  const redis = /^rediss?:\/\//i.test(target.location)
  if (!redis && target.secrets.length === 0) return text
  let clean = text.replaceAll(target.location, () => target.shown)
  // Longest first, so that one secret inside another leaves nothing behind
  const secrets = [...target.secrets].sort((a, b) => b.length - a.length)
  for (const secret of secrets) {
    clean = clean.replaceAll(`:${secret}@`, `:${HIDDEN}@`).replaceAll(`=${secret}`, `=${HIDDEN}`)
  }
  if (!redis || secrets.length === 0) return clean
  // Anywhere else too, except in the name of the host, which is printed anyway: it may contain the password
  const literal = (part: string) => part.replace(/[\\^$.*+?()[\]{}|]/g, '\\$&')
  const host = new URL(target.location).hostname.replace(/^\[|\]$/g, '')
  const longer = secrets.filter(secret => secret.length > host.length).map(literal)
  const shorter = secrets.filter(secret => secret.length <= host.length).map(literal)
  // At one place in the text the first part that fits is taken, so the longest comes first
  const parts = new RegExp([...longer, `(?<![\\w.-])(${literal(host)})(?![\\w-]|\\.\\w)`, ...shorter].join('|'), 'g')
  return clean.replace(parts, (_part, name?: string) => name ?? HIDDEN)
}

export interface OpenStore {
  target: StoreTarget
  queue: Exyron
  backend: BackendAdapter
  /** Disconnect. Safe to call more than once. */
  close(): Promise<void>
}

/**
 * Import the one storage package this store needs and connect through it, giving up
 * after `limit` milliseconds on a server that accepts the connection and then says nothing.
 */
export async function openStore(target: StoreTarget, limit = CONNECT_LIMIT): Promise<OpenStore> {
  if (target.kind === 'sqlite' && !existsSync(target.location)) {
    throw new CliError(`no SQLite file at ${target.location}`)
  }
  const queue = new Exyron()
  queue.use(await storagePlugin(target))

  let closing: Promise<void> | undefined
  const close = () => closing ??= queue.stop({ timeout: 0 }).then(() => {})

  let timer: NodeJS.Timeout | undefined
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`no answer within ${limit / 1000} seconds`)), limit)
  })
  try {
    await Promise.race([queue.start(), expired])
  } catch (error) {
    // Not awaited: a client that never got through may take its time to give up
    void close().catch(() => {})
    // The library puts the code in front of what it says; the sentence is clear without it
    const reason = withoutSecrets(errorMessage(error), target).replace('[FORMAT_MISMATCH] ', '')
    throw new CliError(`cannot connect to ${target.shown}: ${reason}`, { cause: error })
  } finally {
    clearTimeout(timer)
  }
  return { target, queue, backend: queue.getExposed('backend') as unknown as BackendAdapter, close }
}

async function storagePlugin(target: StoreTarget): Promise<ExyronPlugin> {
  const packageName = `@exyron/backend-${target.kind}`
  try {
    switch (target.kind) {
      case 'redis': {
        const { redis } = await import('@exyron/backend-redis')
        return redis({ url: target.location, skipSchemaSetup: true, ...(target.prefix === undefined ? {} : { keyPrefix: target.prefix }) })
      }
      case 'postgres': {
        const { postgres } = await import('@exyron/backend-postgres')
        return postgres({ connectionString: target.location, max: 2, skipSchemaSetup: true })
      }
      case 'sqlite': {
        const { sqlite } = await import('@exyron/backend-sqlite')
        return sqlite({ path: target.location, skipSchemaSetup: true })
      }
    }
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ERR_MODULE_NOT_FOUND') {
      throw new CliError(`a ${target.kind} store needs the ${packageName} package, which is not installed`, { cause: error })
    }
    throw error
  }
}
