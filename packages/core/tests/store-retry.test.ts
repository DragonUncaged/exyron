import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { ExyronError, StoreRetry } from '../src/index.js'

const down = new Error('down')
const coded = (code: string) => Object.assign(new Error(code), { code })
const unknownOutcome = expect.stringMatching(/did not answer in time.*unknown whether the job was stored/)

describe('StoreRetry', () => {
  let retry: StoreRetry
  let told: Array<[string, boolean]>
  const tell = (error: Error, willRetry: boolean) => { told.push([error.message, willRetry]) }

  beforeEach(() => {
    vi.useFakeTimers()
    retry = new StoreRetry()
    told = []
  })

  afterEach(() => { vi.useRealTimers() })

  it('tries again with growing pauses, of ten seconds at most, until it is stored', async () => {
    const start = Date.now()
    const tries: number[] = []
    const stored = retry.run(async () => { tries.push(Date.now() - start); if (tries.length < 11) throw down }, tell)
    await vi.advanceTimersByTimeAsync(60_000)
    expect(await stored).toBe(true)
    const pauses = tries.slice(1).map((at, i) => at - tries[i]!)
    expect(pauses).toEqual([100, 200, 400, 800, 1600, 3200, 6400, 10_000, 10_000, 10_000])
    expect(told).toEqual(Array(10).fill(['down', true]))
  })

  it('takes an id that is taken for one it stored itself', async () => {
    expect(await retry.run(async () => { throw coded('JOB_EXISTS') }, tell)).toBe(true)
    expect(told).toEqual([])
  })

  it.each(['FORMAT_MISMATCH', 'INVALID_JOB', 'INVALID_QUEUE', '22P02', '23502'])('does not try again after %s', async code => {
    expect(await retry.run(async () => { throw coded(code) }, tell)).toBe(false)
    expect(told).toEqual([[code, false]])
  })

  it('goes on after any other code', async () => {
    const store = vi.fn().mockRejectedValueOnce(coded('ECONNREFUSED')).mockRejectedValueOnce(new ExyronError('STORAGE_TIMEOUT', 'late')).mockResolvedValue('id')
    const stored = retry.run(store, tell)
    await vi.advanceTimersByTimeAsync(1000)
    expect(await stored).toBe(true)
  })

  it('tries at once when it stops, goes on while there is time, and then says that it gave up', async () => {
    const store = vi.fn().mockRejectedValue(down)
    const stored = retry.run(store, tell)
    await vi.advanceTimersByTimeAsync(30_000)
    const before = store.mock.calls.length
    const stopping = retry.stop()
    await vi.advanceTimersByTimeAsync(0)
    expect(store).toHaveBeenCalledTimes(before + 1)
    await vi.advanceTimersByTimeAsync(4500)
    await stopping
    expect(await stored).toBe(false)
    expect(store.mock.calls.length).toBeGreaterThan(before + 10)
    expect(told.at(-2)).toEqual(['down', true])
    expect(told.at(-1)).toEqual(['down', false])
  })

  it('reports an unknown outcome and ignores a late success from the store', async () => {
    let answer!: () => void
    const stored = retry.run(() => new Promise<void>(resolve => { answer = resolve }), tell)
    const stopping = retry.stop()
    await vi.advanceTimersByTimeAsync(4500)
    await stopping
    expect(told).toEqual([[unknownOutcome, false]])
    expect(await stored).toBe(false)
    answer()
    await vi.advanceTimersByTimeAsync(0)
    expect(await retry.run(async () => { throw down }, tell)).toBe(false)
    expect(told).toEqual([
      [unknownOutcome, false],
      ['down', false],
    ])
  })

  it('works again after a new start, without the runs from before', async () => {
    let reject!: (error: Error) => void
    const old = retry.run(() => new Promise((_, no) => { reject = no }), tell)
    void retry.stop()
    await vi.advanceTimersByTimeAsync(4500)
    retry.start()
    reject(down)
    expect(await old).toBe(false)
    const stored = retry.run(vi.fn().mockRejectedValueOnce(down).mockResolvedValue('id'), tell)
    await vi.advanceTimersByTimeAsync(100)
    expect(await stored).toBe(true)
    expect(told).toEqual([
      [unknownOutcome, false],
      ['down', true],
    ])
  })

  it('does not keep the process alive', async () => {
    vi.useRealTimers()
    const timers = () => process.getActiveResourcesInfo().filter(name => name === 'Timeout').length
    const before = timers()
    void retry.run(async () => { throw down }, tell)
    await vi.waitFor(() => expect(told).toHaveLength(1))
    expect(timers()).toBeLessThanOrEqual(before)
  })
})
