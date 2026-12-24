import type { BackendAdapter } from '@exyron/core'
import type { WalEntry, WriteAheadLog } from './wal.js'

export interface RecoveryBackend {
  nack: BackendAdapter['nack']
  getJob?(jobId: string): Promise<{ status: string } | null>
}

export interface RecoveryOpts {
  onRecoverActiveJob?:
    | 'requeue'
    | 'fail'
    | ((job: { jobId: string; attempt: number }) => Promise<'requeue' | 'fail' | 'dead-letter'>)
}

/**
 * Scan the WAL and recover any orphaned active jobs.
 *
 * Find unfinished claims in the WAL and apply the configured recovery action
 * only while the backend still holds the job under the recorded token.
 *
 * Returns the list of recovered job IDs.
 */
export async function recoverFromWal(
  wal: WriteAheadLog,
  backend: RecoveryBackend,
  opts: RecoveryOpts,
): Promise<string[]> {
  const claims = new Map<string, WalEntry & { completionToken: string }>()
  for (const entry of wal.readEntries()) {
    const { completionToken } = entry
    if (typeof completionToken !== 'string' || !completionToken) continue
    const key = JSON.stringify([entry.jobId, completionToken])
    claims.set(key, { ...entry, completionToken })
  }

  const recovered: string[] = []

  for (const { jobId, completionToken, status } of claims.values()) {
    if (status !== 'active') continue
    if (backend.getJob && (await backend.getJob(jobId))?.status !== 'active') continue

    const action = opts.onRecoverActiveJob ?? 'requeue'
    const decision = typeof action === 'function' ? await action({ jobId, attempt: 0 }) : action
    const applied = await backend.nack(jobId, {
      requeue: decision === 'requeue',
      ...(decision === 'dead-letter' ? { deadLetter: true } : {}),
      completionToken,
    })
    if (applied === true) recovered.push(jobId)
  }

  // Clear the WAL after a successful recovery pass
  wal.clear()

  return recovered
}
