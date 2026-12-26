import { expect, it, vi } from 'vitest'
import { FormatGuard } from '../src/format-guard.js'
import { gate } from './support/lifecycle-suite.js'

it('ignores a retired connection’s check and lets the next connection check independently', async () => {
  const guard = new FormatGuard({ major: 1, minor: 0 })
  const mismatch = vi.fn()
  guard.onMismatch(mismatch)
  const oldRead = gate()
  const newRead = gate()
  const incompatible = { major: 2, minor: 0 }
  const oldCheck = guard.recheck(async () => {
    await oldRead.opened
    guard.check(incompatible)
  })

  guard.accept()
  const read = vi.fn(async () => {
    await newRead.opened
    guard.check(incompatible)
  })
  const newCheck = guard.recheck(read)
  expect(read).toHaveBeenCalledOnce()

  oldRead.open()
  await oldCheck
  expect(guard.refused).toBe(false)
  expect(mismatch).not.toHaveBeenCalled()
  const extraRead = vi.fn(async () => {})
  await guard.recheck(extraRead)
  expect(extraRead).not.toHaveBeenCalled()

  newRead.open()
  await newCheck
  expect(guard.refused).toBe(true)
  expect(mismatch).toHaveBeenCalledOnce()
})
