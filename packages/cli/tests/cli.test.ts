import { describe, it, expect } from 'vitest'
import { createProgram } from '../src/index.js'

describe('CLI', () => {
  it('parses migrate command with --from and --to', () => {
    const program = createProgram()
    program.exitOverride()

    const cmd = program.parse(['node', 'exyron', 'migrate', '--from', 'sqlite:///tmp/a.db', '--to', 'redis://localhost:6379'])
    const migrateCmd = cmd.commands.find(c => c.name() === 'migrate')!
    expect(migrateCmd.opts()['from']).toBe('sqlite:///tmp/a.db')
    expect(migrateCmd.opts()['to']).toBe('redis://localhost:6379')
  })

  it('parses audit verify command with --store', () => {
    const program = createProgram()
    program.exitOverride()

    const cmd = program.parse(['node', 'exyron', 'audit', 'verify', '--store', '/var/log/audit.db'])
    const auditCmd = cmd.commands.find(c => c.name() === 'audit')!
    const verifyCmd = auditCmd.commands.find(c => c.name() === 'verify')!
    expect(verifyCmd.opts()['store']).toBe('/var/log/audit.db')
  })

  it('parses dead replay command with --queue and --limit', () => {
    const program = createProgram()
    const dead = program.commands.find(c => c.name() === 'dead')!
    const replay = dead.commands.find(c => c.name() === 'replay')!
    replay.action(() => {})

    program.parse(['node', 'exyron', 'dead', 'replay', '--queue', 'emails', '--limit', '10'])
    expect(replay.opts()).toMatchObject({ queue: 'emails', limit: 10 })
  })

  it('has no replay command of its own any more', () => {
    const program = createProgram()
    program.configureOutput({ writeOut: () => {}, writeErr: () => {} })
    expect(program.commands.map(c => c.name())).toEqual(['migrate', 'audit', 'queues', 'jobs', 'dead'])
    expect(() => program.parse(['node', 'exyron', 'replay', '--queue', 'emails'])).toThrow(/unknown command 'replay'/)
  })

  it('shows help output', () => {
    const program = createProgram()
    const helpText = program.helpInformation()
    expect(helpText).toContain('exyron')
    expect(helpText).toContain('migrate')
    expect(helpText).toContain('audit')
    expect(helpText).toContain('queues')
    expect(helpText).toContain('jobs')
    expect(helpText).toContain('dead')
  })

  it('shows version', () => {
    const program = createProgram()
    expect(program.version()).toBe('0.1.0')
  })

  it('migrate command errors without required --from', () => {
    const program = createProgram()
    program.exitOverride()
    program.configureOutput({
      writeOut: () => {},
      writeErr: () => {},
    })

    expect(() => {
      program.parse(['node', 'exyron', 'migrate', '--to', 'redis://localhost'])
    }).toThrow()
  })
})
