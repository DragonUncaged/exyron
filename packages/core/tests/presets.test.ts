import { describe, it, expect } from 'vitest'
import { presets, Exyron } from '../src/index.js'

describe('Presets', () => {
  it('defines lite preset with correct plugins', () => {
    expect(presets['lite']).toBeDefined()
    expect(presets['lite']!.plugins).toContain('backend-sqlite')
    expect(presets['lite']!.plugins).toContain('scheduler')
    expect(presets['lite']!.plugins).toContain('crash-recovery')
  })

  it('defines saas preset with correct plugins', () => {
    expect(presets['saas']).toBeDefined()
    expect(presets['saas']!.plugins).toContain('backend-redis')
    expect(presets['saas']!.plugins).toContain('tenancy')
    expect(presets['saas']!.plugins).toContain('workflows')
    expect(presets['saas']!.plugins).toContain('dashboard')
    expect(presets['saas']!.plugins).toContain('metrics')
  })

  it('defines enterprise preset with correct plugins', () => {
    expect(presets['enterprise']).toBeDefined()
    expect(presets['enterprise']!.plugins).toContain('backend-postgres')
    expect(presets['enterprise']!.plugins).toContain('exactly-once')
    expect(presets['enterprise']!.plugins).toContain('audit-log')
    expect(presets['enterprise']!.plugins).toContain('otel-tracing')
    expect(presets['enterprise']!.plugins).toContain('schema-versioning')
  })

  it('Exyron.from() creates instance from preset name', () => {
    const { queue, config } = Exyron.from('lite')
    expect(queue).toBeInstanceOf(Exyron)
    expect(config.plugins).toContain('backend-sqlite')
  })

  it('Exyron.from() merges overrides', () => {
    const { config } = Exyron.from('lite', { plugins: ['custom-plugin'] })
    expect(config.plugins).toContain('backend-sqlite')
    expect(config.plugins).toContain('custom-plugin')
  })

  it('Exyron.from() throws for unknown preset', () => {
    expect(() => Exyron.from('nonexistent')).toThrow('Unknown preset')
  })

  it('Exyron.from() accepts a PresetConfig object', () => {
    const { queue, config } = Exyron.from({ plugins: ['backend-sqlite', 'scheduler'] })
    expect(queue).toBeInstanceOf(Exyron)
    expect(config.plugins).toEqual(['backend-sqlite', 'scheduler'])
  })
})
