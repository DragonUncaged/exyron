import type { AtomicOp, NackOpts } from './types.js'
import { ExyronError } from './errors.js'

export interface FormatVersion {
  major: number
  minor: number
}

/** How often an open store reads its format marker again. A major upgrade waits for longer than two turns. */
export const FORMAT_CHECK_INTERVAL = 20_000

const MISMATCH = 'FORMAT_MISMATCH'

/**
 * Whether a storage package may use the store it has open. The package reads and writes the
 * marker that says which version of the storage format the store holds; this class judges it.
 */
export class FormatGuard {
  private readonly listeners = new Set<(error: Error) => void>()
  private refusal: string | undefined
  private rechecking: symbol | undefined

  /** `version` is the one the storage package was made for. */
  constructor(readonly version: FormatVersion) {}

  /** Whether the open store has turned out to hold another major version. It stays so until the next connection. */
  get refused(): boolean {
    return this.refusal !== undefined
  }

  /** Call `listener` when an open store turns out to hold another major version. */
  onMismatch(listener: (error: Error) => void): void {
    this.listeners.add(listener)
  }

  /** Start over with a store whose marker was just checked. */
  accept(): void {
    this.refusal = undefined
    this.rechecking = undefined
  }

  /** Throws unless the store holds this major version. Undefined stands for a store without a marker. */
  check(marker: unknown): void {
    if (marker === undefined) return
    const { major, minor } = Object(marker) as Partial<FormatVersion>
    const known = `this version of Exyron uses format ${this.version.major}.${this.version.minor}`
    if (!Number.isInteger(major) || !Number.isInteger(minor)) {
      const shown = (JSON.stringify(marker) ?? String(marker)).slice(0, 100)
      throw new ExyronError(MISMATCH, `The store has a format marker that cannot be read (${shown}), and ${known}`)
    }
    if (major !== this.version.major) {
      throw new ExyronError(MISMATCH, `The store holds format ${major}.${minor}, and ${known}`)
    }
  }

  /**
   * Look at the marker of an open store again. A check that cannot be made changes nothing:
   * the next turn tries again.
   */
  async recheck(check: () => Promise<void>): Promise<void> {
    if (this.rechecking || this.refused) return
    const pending = this.rechecking = Symbol()
    try {
      await check()
    } catch (error) {
      if (this.rechecking === pending && (error as { code?: unknown }).code === MISMATCH) this.refuse(error as Error)
    } finally {
      if (this.rechecking === pending) this.rechecking = undefined
    }
  }

  /** Throws once the open store has turned out to hold another major version. */
  assertUsable(): void {
    if (this.refusal !== undefined) throw new ExyronError(MISMATCH, this.refusal)
  }

  /** The same for a nack, which may still store the outcome of a job that the caller holds. */
  assertNack(opts?: NackOpts): void {
    if (opts?.fromStatuses !== undefined && opts.completionToken === undefined) this.assertUsable()
  }

  /** The same for a group of operations. */
  assertOps(ops: AtomicOp[]): void {
    for (const op of ops) {
      if (op.type === 'nack') this.assertNack(op.opts)
      else if (op.type === 'enqueue' || (op.type === 'update' && op.completionToken === undefined)) this.assertUsable()
    }
  }

  private refuse(error: Error): void {
    this.refusal = error.message.replace(`[${MISMATCH}] `, '')
    for (const listener of this.listeners) listener(error)
  }
}
