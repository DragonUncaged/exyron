import { readFileSync } from 'node:fs'
import { describe, expect, it } from 'vitest'
import { backoffDelay, decide } from '../../../spec/vectors.mjs'
import { Exyron } from '../src/index.js'

const read = (name: string): any[] =>
  JSON.parse(readFileSync(new URL(`../../../spec/vectors/${name}.json`, import.meta.url), 'utf8'))

describe('The vectors in spec/', () => {
  it.each(read('backoff'))('waits before a retry: $backoff, attempt $attempt, base $backoffBase, cap $backoffCap', ({ delay, ...vector }) => {
    expect(backoffDelay(Exyron, vector)).toBe(delay)
  })

  it.each(read('failures'))('decides after a failure: $name', async ({ decision, ...vector }) => {
    expect(await decide(Exyron, vector)).toEqual(decision)
  })
})
