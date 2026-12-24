import type { ExyronPlugin, Kernel } from '@exyron/core'
import { SQLiteBackendAdapter } from './adapter.js'

export interface SQLiteOpts {
  path: string // ':memory:' for in-memory, or file path
  skipSchemaSetup?: boolean
}

export function sqlite(opts: SQLiteOpts): ExyronPlugin {
  const adapter = new SQLiteBackendAdapter(opts)
  return {
    name: 'backend-sqlite',
    version: '0.1.0',
    provides: 'backend',
    init(kernel: Kernel) {
      kernel.expose('backend', adapter as unknown as Record<string, unknown>)
    },
    async start() { await adapter.connect() },
    async stop() { await adapter.disconnect() },
  }
}

export { SQLiteBackendAdapter } from './adapter.js'
export type { SQLiteAdapterOpts } from './adapter.js'
