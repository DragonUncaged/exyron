import { createServer } from 'node:net'
import type { AddressInfo, Socket } from 'node:net'
import { describe, expect, it } from 'vitest'
import { CliError, UsageError } from '../src/errors.js'
import { openStore, parseStore, resolveStore, withoutSecrets } from '../src/store.js'

describe('naming a store', () => {
  it('tells the three kinds of store apart', () => {
    expect(parseStore('redis://localhost:6380/2')).toMatchObject({ kind: 'redis', location: 'redis://localhost:6380/2' })
    expect(parseStore('rediss://cache.example.com')).toMatchObject({ kind: 'redis' })
    expect(parseStore('REDIS://localhost')).toMatchObject({ kind: 'redis' })
    expect(parseStore('postgres://localhost/app')).toMatchObject({ kind: 'postgres', location: 'postgres://localhost/app' })
    expect(parseStore('postgresql://localhost/app')).toMatchObject({ kind: 'postgres' })
    expect(parseStore('./queue.db')).toEqual({ kind: 'sqlite', location: './queue.db', shown: 'sqlite:./queue.db', secrets: [] })
  })

  it('takes a SQLite file as a path or after "sqlite:"', () => {
    expect(parseStore('/var/lib/app/queue.db').location).toBe('/var/lib/app/queue.db')
    expect(parseStore('sqlite:queue.db').location).toBe('queue.db')
    expect(parseStore('sqlite:///var/lib/app/queue.db').location).toBe('/var/lib/app/queue.db')
    expect(parseStore('sqlite://queue.db').location).toBe('queue.db')
    expect(parseStore('C:\\data\\queue.db').location).toBe('C:\\data\\queue.db')
    expect(parseStore('data/2026:queue.db').location).toBe('data/2026:queue.db')
  })

  it('refuses a store it cannot use, without repeating what it was given', () => {
    for (const value of ['mysql://app:hunter2@db/app', 'https://app:hunter2@example.com', 'redis://app:hunter2@[bad']) {
      const refusal = (() => { try { parseStore(value) } catch (error) { return error } })()
      expect(refusal).toBeInstanceOf(UsageError)
      expect((refusal as Error).message).not.toContain('hunter2')
    }
    expect(() => parseStore(':memory:')).toThrow(UsageError)
    expect(() => parseStore('sqlite::memory:')).toThrow(UsageError)
    expect(() => parseStore('sqlite:')).toThrow(UsageError)
  })

  it('takes the store from the option, or else from the environment', () => {
    const env = { EXYRON_STORE: 'redis://from-env:6380' }
    expect(resolveStore({}, env).location).toBe('redis://from-env:6380')
    expect(resolveStore({ store: './queue.db' }, env)).toMatchObject({ kind: 'sqlite', location: './queue.db' })
    expect(resolveStore({ store: ' ./queue.db ' }, {}).location).toBe('./queue.db')
  })

  it('asks for a store when none is named', () => {
    for (const env of [{}, { EXYRON_STORE: '' }, { EXYRON_STORE: '  ' }]) {
      expect(() => resolveStore({}, env)).toThrow(UsageError)
      expect(() => resolveStore({}, env)).toThrow(/--store .* EXYRON_STORE/)
    }
  })

  it('takes a key prefix for Redis only', () => {
    expect(resolveStore({ store: 'redis://localhost:6380', prefix: 'shop' }, {}).prefix).toBe('shop')
    expect(resolveStore({ store: 'redis://localhost:6380' }, {})).not.toHaveProperty('prefix')
    expect(() => resolveStore({ store: 'redis://localhost:6380', prefix: '' }, {})).toThrow(UsageError)
    expect(() => resolveStore({ store: './queue.db', prefix: 'shop' }, {})).toThrow(UsageError)
    expect(() => resolveStore({ store: 'postgres://localhost/app', prefix: 'shop' }, {})).toThrow(/Redis/)
  })
})

describe('hiding the password', () => {
  it('shows the URL with the password replaced', () => {
    expect(parseStore('redis://:hunter2@localhost:6380/2').shown).toBe('redis://:***@localhost:6380/2')
    expect(parseStore('rediss://app:hunter2@cache.example.com').shown).toBe('rediss://app:***@cache.example.com')
    expect(parseStore('postgres://app:hunter2@db.example.com:5433/shop?sslmode=require').shown)
      .toBe('postgres://app:***@db.example.com:5433/shop?sslmode=require')
  })

  it('leaves a URL without a password as it is', () => {
    expect(parseStore('redis://localhost:6380').shown).toBe('redis://localhost:6380')
    expect(parseStore('postgres://app@db.example.com/shop')).toMatchObject({ shown: 'postgres://app@db.example.com/shop', secrets: [] })
  })

  it('keeps the connection string it connects with whole', () => {
    expect(parseStore('postgres://app:hunter2@db.example.com/shop').location).toBe('postgres://app:hunter2@db.example.com/shop')
  })

  it('hides a password with reserved characters, written either way', () => {
    const target = parseStore('postgres://app:p%40ss%2Fw%3Ard@db.example.com/shop')
    expect(target.shown).toBe('postgres://app:***@db.example.com/shop')
    expect(target.secrets).toEqual(expect.arrayContaining(['p%40ss%2Fw%3Ard', 'p@ss/w:rd']))
  })

  it('hides a password given as a parameter', () => {
    const target = parseStore('postgres://app@db.example.com/shop?password=hunter2&sslmode=require')
    expect(target.shown).not.toContain('hunter2')
    expect(target.shown).toContain('sslmode=require')
    expect(target.secrets).toContain('hunter2')
  })

  it('takes the password out of a text that repeats the URL', () => {
    const target = parseStore('redis://app:hunter2@localhost:6380/2')
    expect(withoutSecrets('cannot reach redis://app:hunter2@localhost:6380/2', target)).toBe('cannot reach redis://app:***@localhost:6380/2')
    expect(withoutSecrets('tried redis://app:hunter2@localhost:6380 twice', target)).toBe('tried redis://app:***@localhost:6380 twice')
    expect(withoutSecrets('password=hunter2 refused', target)).toBe('password=*** refused')
  })

  it('leaves the name of the Redis host whole when the password is part of it', () => {
    const target = parseStore('redis://app:cache@my-cache.example.com:6380')
    expect(withoutSecrets('getaddrinfo ENOTFOUND my-cache.example.com', target)).toBe('getaddrinfo ENOTFOUND my-cache.example.com')
    expect(withoutSecrets('connect ECONNREFUSED 127.0.0.1:6380', parseStore('redis://:127@127.0.0.1:6380'))).toBe('connect ECONNREFUSED 127.0.0.1:6380')
    expect(withoutSecrets('connect ECONNREFUSED ::1:6380', parseStore('redis://:1@[::1]:6380'))).toBe('connect ECONNREFUSED ::1:6380')
  })

  it('still hides the password everywhere else, however it and the host overlap', () => {
    const target = parseStore('redis://app:cache@my-cache.example.com:6380')
    expect(withoutSecrets('sent cache to my-cache.example.com, got cache', target)).toBe('sent *** to my-cache.example.com, got ***')
    expect(withoutSecrets('tried redis://app:cache@my-cache.example.com twice', target)).toBe('tried redis://app:***@my-cache.example.com twice')
    // Another name around it is not the host
    expect(withoutSecrets('not-my-cache.example.com my-cache.example.com.cache', target)).toBe('not-my-***.example.com my-***.example.com.***')

    const same = parseStore('redis://:queue-host@queue-host:6380')
    expect(withoutSecrets('redis://:queue-host@queue-host:6380/1 password=queue-host', same)).toBe('redis://:***@queue-host:6380/1 password=***')
    const longer = parseStore('redis://:s3-queue-host-x@queue-host:6380')
    expect(withoutSecrets('ERR s3-queue-host-x at queue-host', longer)).toBe('ERR *** at queue-host')
    const spaced = parseStore('redis://:at%20queue-host%20now@queue-host:6380')
    expect(withoutSecrets('sent at queue-host now', spaced)).toBe('sent ***')
    const after = parseStore('redis://:queue-host%20now@queue-host:6380')
    expect(withoutSecrets('sent queue-host now', after)).toBe('sent ***')
  })

  it('leaves alone a word that only happens to equal the password', () => {
    // A user, a database and a password of the same name are common on a test server
    const target = parseStore('postgres://exyron:exyron@localhost:5433/exyron')
    expect(target.shown).toBe('postgres://exyron:***@localhost:5433/exyron')
    expect(withoutSecrets('database "exyron" does not exist', target)).toBe('database "exyron" does not exist')
    expect(withoutSecrets('no SQLite file at ./queue.db', parseStore('./queue.db'))).toBe('no SQLite file at ./queue.db')
  })
})

describe('opening a store', () => {
  it('refuses a SQLite file that does not exist, and does not create it', async () => {
    const path = `/nonexistent-${process.pid}/queue.db`
    await expect(openStore(parseStore(path))).rejects.toThrow(CliError)
    await expect(openStore(parseStore(path))).rejects.toThrow(`no SQLite file at ${path}`)
  })

  it('gives up on a server that accepts the connection and never answers', async () => {
    const sockets: Socket[] = []
    const silent = createServer(socket => { sockets.push(socket) })
    await new Promise<void>(resolve => silent.listen(0, '127.0.0.1', resolve))
    const { port } = silent.address() as AddressInfo
    try {
      for (const store of [`redis://app:hunter2@127.0.0.1:${port}`, `postgres://app:hunter2@127.0.0.1:${port}/shop`]) {
        const started = Date.now()
        const refusal = await openStore(parseStore(store), 300).catch((error: unknown) => error)
        expect(refusal).toBeInstanceOf(CliError)
        expect((refusal as Error).message).toBe(`cannot connect to ${store.replace('hunter2', '***')}: no answer within 0.3 seconds`)
        expect(Date.now() - started).toBeLessThan(5000)
      }
    } finally {
      for (const socket of sockets) socket.destroy()
      await new Promise(resolve => silent.close(resolve))
    }
  })
})
