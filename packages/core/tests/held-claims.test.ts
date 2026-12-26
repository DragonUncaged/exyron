import { describe, expect, it, vi } from 'vitest'
import { HeldClaims, createJob } from '../src/index.js'
import type { DequeuedJob } from '../src/index.js'

const claim = (id: string, completionToken: string): DequeuedJob => ({ ...createJob('work', {}), id, completionToken })

describe('the jobs a storage package answers for', () => {
  it('are confirmed with one call, until they are let go under their token', async () => {
    const held = new HeldClaims()
    const store = vi.fn(async (ids: string[]) => ids)
    await held.confirm(store)
    expect(store).not.toHaveBeenCalled()

    held.add([claim('a', '1'), claim('b', '2'), claim('c', '3')])
    held.letGo('a', '1')
    held.letGo('b', 'another')
    held.letGoOnNack('c', { completionToken: '3', fromStatuses: ['dead'] })
    await held.confirm(store)
    expect(store.mock.calls).toEqual([[['b', 'c'], ['2', '3']]])
  })

  it('are forgotten when the store no longer has them under that token, but not a newer claim', async () => {
    const held = new HeldClaims()
    held.add([claim('a', '1'), claim('b', '2'), claim('c', '3')])
    await held.confirm(async () => {
      held.add([claim('b', '4')]) // claimed again while the store answers
      return ['c']
    })
    const store = vi.fn(async (ids: string[]) => ids)
    await held.confirm(store)
    expect(store.mock.calls).toEqual([[['b', 'c'], ['4', '3']]])
  })

  it('are all asked for again when the store did not answer', async () => {
    const held = new HeldClaims()
    held.add([claim('a', '1')])
    await held.confirm(async () => { throw new Error('connection lost') })
    const store = vi.fn(async (ids: string[]) => ids)
    await held.confirm(store)
    expect(store).toHaveBeenCalledTimes(1)
    held.clear()
    await held.confirm(store)
    expect(store).toHaveBeenCalledTimes(1)
  })

  it('are not asked for twice at the same time', async () => {
    const held = new HeldClaims()
    held.add([claim('a', '1')])
    let answer!: (ids: string[]) => void
    const store = vi.fn(() => new Promise<string[]>(resolve => { answer = resolve }))
    const first = held.confirm(store)
    await held.confirm(store)
    expect(store).toHaveBeenCalledTimes(1)
    answer(['a'])
    await first
  })
})
