import { describe, it, expect } from 'vitest'
import {
  ExyronError,
  PluginError,
  DependencyError,
  CircularDependencyError,
  RateLimitError,
  DuplicateJobError,
  SchemaError,
  errorMessage,
  toError,
} from '../src/errors.js'

describe('ExyronError', () => {
  it('is an instance of Error', () => {
    const err = new ExyronError('SOME_CODE', 'something went wrong')
    expect(err).toBeInstanceOf(Error)
    expect(err).toBeInstanceOf(ExyronError)
  })

  it('has the correct code and message', () => {
    const err = new ExyronError('MY_CODE', 'my message')
    expect(err.code).toBe('MY_CODE')
    expect(err.message).toBe('[MY_CODE] my message')
  })

  it('stores context when provided', () => {
    const ctx = { jobId: 'abc', attempt: 2 }
    const err = new ExyronError('CTX_CODE', 'with context', ctx)
    expect(err.context).toEqual(ctx)
  })

  it('context is undefined when not provided', () => {
    const err = new ExyronError('NO_CTX', 'no context')
    expect(err.context).toBeUndefined()
  })

  it('has name set to ExyronError', () => {
    const err = new ExyronError('X', 'y')
    expect(err.name).toBe('ExyronError')
  })
})

describe('PluginError', () => {
  it('is an instance of ExyronError and Error', () => {
    const err = new PluginError('my-plugin', 'failed to start')
    expect(err).toBeInstanceOf(Error)
    expect(err).toBeInstanceOf(ExyronError)
    expect(err).toBeInstanceOf(PluginError)
  })

  it('has code PLUGIN_ERROR', () => {
    const err = new PluginError('my-plugin', 'something broke')
    expect(err.code).toBe('PLUGIN_ERROR')
  })

  it('includes the plugin name in the message', () => {
    const err = new PluginError('my-plugin', 'something broke')
    expect(err.message).toContain('my-plugin')
    expect(err.message).toBe('[PLUGIN_ERROR] [my-plugin] something broke')
  })

  it('exposes pluginName property', () => {
    const err = new PluginError('auth-plugin', 'token expired')
    expect(err.pluginName).toBe('auth-plugin')
  })

  it('stores optional context', () => {
    const ctx = { reason: 'timeout' }
    const err = new PluginError('test-plugin', 'timed out', ctx)
    expect(err.context).toEqual(ctx)
  })
})

describe('DependencyError', () => {
  it('is an instance of ExyronError', () => {
    const err = new DependencyError('scheduler', 'backend')
    expect(err).toBeInstanceOf(ExyronError)
  })

  it('has code MISSING_DEPENDENCY', () => {
    const err = new DependencyError('scheduler', 'backend')
    expect(err.code).toBe('MISSING_DEPENDENCY')
  })

  it('message includes plugin name and missing dependency', () => {
    const err = new DependencyError('scheduler', 'backend')
    expect(err.message).toContain('scheduler')
    expect(err.message).toContain('backend')
  })

  it('message includes install suggestion with all backend options', () => {
    const err = new DependencyError('scheduler', 'backend')
    expect(err.message).toContain('@exyron/backend-sqlite')
    expect(err.message).toContain('@exyron/backend-redis')
    expect(err.message).toContain('@exyron/backend-postgres')
  })

  it('stores pluginName and missingDep in context', () => {
    const err = new DependencyError('worker', 'cache')
    expect(err.context).toEqual({ pluginName: 'worker', missingDep: 'cache' })
  })
})

describe('CircularDependencyError', () => {
  it('is an instance of ExyronError', () => {
    const err = new CircularDependencyError(['a', 'b', 'a'])
    expect(err).toBeInstanceOf(ExyronError)
  })

  it('has code CIRCULAR_DEPENDENCY', () => {
    const err = new CircularDependencyError(['a', 'b', 'a'])
    expect(err.code).toBe('CIRCULAR_DEPENDENCY')
  })

  it('message shows the full dependency chain with arrows', () => {
    const chain = ['plugin-a', 'plugin-b', 'plugin-c', 'plugin-a']
    const err = new CircularDependencyError(chain)
    expect(err.message).toContain('plugin-a → plugin-b → plugin-c → plugin-a')
  })

  it('stores the chain in context', () => {
    const chain = ['x', 'y', 'x']
    const err = new CircularDependencyError(chain)
    expect(err.context).toEqual({ chain })
  })
})

describe('RateLimitError', () => {
  it('is an instance of ExyronError', () => {
    const err = new RateLimitError('tenant-123', 5000)
    expect(err).toBeInstanceOf(ExyronError)
  })

  it('has code RATE_LIMIT_EXCEEDED', () => {
    const err = new RateLimitError('tenant-123', 5000)
    expect(err.code).toBe('RATE_LIMIT_EXCEEDED')
  })

  it('message includes the tenant id', () => {
    const err = new RateLimitError('tenant-abc', 3000)
    expect(err.message).toContain('tenant-abc')
  })

  it('exposes retryAfter property', () => {
    const err = new RateLimitError('t1', 2500)
    expect(err.retryAfter).toBe(2500)
  })

  it('stores tenantId and retryAfter in context', () => {
    const err = new RateLimitError('t-99', 1000)
    expect(err.context).toEqual({ tenantId: 't-99', retryAfter: 1000 })
  })
})

describe('DuplicateJobError', () => {
  it('is an instance of ExyronError', () => {
    const err = new DuplicateJobError('idem-key-1', 'job-001')
    expect(err).toBeInstanceOf(ExyronError)
  })

  it('has code DUPLICATE_JOB', () => {
    const err = new DuplicateJobError('idem-key-1', 'job-001')
    expect(err.code).toBe('DUPLICATE_JOB')
  })

  it('message includes the idempotency key', () => {
    const err = new DuplicateJobError('my-unique-key', 'job-002')
    expect(err.message).toContain('my-unique-key')
  })

  it('exposes existingJobId property', () => {
    const err = new DuplicateJobError('key-xyz', 'job-999')
    expect(err.existingJobId).toBe('job-999')
  })

  it('stores idempotencyKey and existingJobId in context', () => {
    const err = new DuplicateJobError('k1', 'j1')
    expect(err.context).toEqual({ idempotencyKey: 'k1', existingJobId: 'j1' })
  })
})

describe('SchemaError', () => {
  it('is an instance of ExyronError', () => {
    const err = new SchemaError('send-email', 1, 2, ['missing field: to'])
    expect(err).toBeInstanceOf(ExyronError)
  })

  it('has code SCHEMA_MISMATCH', () => {
    const err = new SchemaError('send-email', 1, 2, [])
    expect(err.code).toBe('SCHEMA_MISMATCH')
  })

  it('message includes job name and version numbers', () => {
    const err = new SchemaError('send-email', 1, 2, [])
    expect(err.message).toContain('send-email')
    expect(err.message).toContain('v1')
    expect(err.message).toContain('v2')
  })

  it('exposes jobName, foundVersion, expectedVersion properties', () => {
    const err = new SchemaError('process-payment', 3, 5, [])
    expect(err.jobName).toBe('process-payment')
    expect(err.foundVersion).toBe(3)
    expect(err.expectedVersion).toBe(5)
  })

  it('exposes validationErrors array', () => {
    const errs = ['missing field: amount', 'invalid type: currency']
    const err = new SchemaError('process-payment', 1, 2, errs)
    expect(err.validationErrors).toEqual(errs)
  })

  it('stores all fields in context', () => {
    const validationErrors = ['bad field']
    const err = new SchemaError('job-x', 2, 4, validationErrors)
    expect(err.context).toEqual({
      jobName: 'job-x',
      foundVersion: 2,
      expectedVersion: 4,
      validationErrors,
    })
  })
})

/** What Node gives for a refused `localhost`: a bundle without a message of its own */
const refused = () => Object.assign(new AggregateError([
  new Error('connect ECONNREFUSED ::1:1'),
  new Error('connect ECONNREFUSED 127.0.0.1:1'),
]), { code: 'ECONNREFUSED' })

const bothRefused = 'connect ECONNREFUSED ::1:1; connect ECONNREFUSED 127.0.0.1:1'

const withMessage = (message: unknown, more: object = {}) => Object.assign(new TypeError(), { message }, more)

const throwing = (target: object, ...keys: string[]) => {
  for (const key of keys) Object.defineProperty(target, key, { get() { throw new Error('getter') } })
  return target
}

const holdingItself = () => {
  const bundle = new AggregateError([])
  bundle.errors.push(bundle)
  return bundle
}

const spoken: Array<[string, unknown, string]> = [
  ['an error', new Error('boom'), 'boom'],
  ['an error of the library', new ExyronError('A_CODE', 'boom'), '[A_CODE] boom'],
  ['an error with space around its message', new Error(' boom\n'), ' boom\n'],
  ['a bundle with a message', new AggregateError([new Error('one')], 'all failed'), 'all failed'],
  ['a bundle without a message', refused(), bothRefused],
  ['a bundle in a bundle', new AggregateError([refused(), new Error('last')]), `${bothRefused}; last`],
  ['a bundle of equal errors', new AggregateError([new Error('same'), new Error('same')]), 'same'],
  ['a bundle of anything', new AggregateError(['text', '', null, new Error('')]), 'text; null; Error'],
  ['an empty bundle', new AggregateError([]), 'AggregateError'],
  ['a bundle that holds itself', holdingItself(), 'AggregateError'],
  ['an empty message', new TypeError(''), 'TypeError'],
  ['a blank message', new TypeError(' \n'), 'TypeError'],
  ['an empty message and a code', withMessage('', { code: 'EPIPE' }), 'EPIPE'],
  ['a message that is no text', withMessage({ detail: 1 }), 'TypeError'],
  ['a missing message', withMessage(undefined), 'TypeError'],
  ['an error that names nothing', withMessage('', { name: '' }), 'Unknown error'],
  ['a message that throws', throwing(new TypeError('x'), 'message'), 'TypeError'],
  ['nothing but getters that throw', throwing(new Error('x'), 'message', 'errors', 'code', 'name'), 'Unknown error'],
  ['a text', 'boom', 'boom'],
  ['a text resembling an object tag', '[object File]', '[object File]'],
  ['an empty text', '', 'Unknown error'],
  ['a number', 42, '42'],
  ['null', null, 'null'],
  ['undefined', undefined, 'undefined'],
  ['a symbol', Symbol('boom'), 'Symbol(boom)'],
  ['an object with a message', { message: 'boom' }, 'boom'],
  ['an object that says nothing', {}, 'Unknown error'],
  ['an object without a prototype', Object.create(null), 'Unknown error'],
  ['one with a message', Object.assign(Object.create(null), { message: 'boom' }), 'boom'],
  ['an object whose conversion throws', { toString() { throw new Error('no') } }, 'Unknown error'],
]

describe('errorMessage', () => {
  it.each(spoken)('says what went wrong for %s', (_what, thrown, text) => {
    expect(errorMessage(thrown)).toBe(text)
  })

  it('survives a revoked proxy', () => {
    const { proxy, revoke } = Proxy.revocable({}, {})
    revoke()
    expect(errorMessage(proxy)).toBe('Unknown error')
  })

  it('survives a very deep bundle', () => {
    let bundle: unknown = new Error('bottom')
    for (let depth = 0; depth < 5_000; depth++) bundle = new AggregateError([bundle])
    expect(errorMessage(bundle)).toMatch(/\S/)
  })
})

describe('toError', () => {
  it.each(spoken.filter(([, thrown]) => thrown instanceof Error))(
    'keeps the same object for %s', (_what, thrown) => {
      expect(toError(thrown)).toBe(thrown)
    })

  it.each(spoken.filter(([, thrown]) => !(thrown instanceof Error)))(
    'gives an Error for %s', (_what, thrown, text) => {
      const error = toError(thrown)
      expect(error).toBeInstanceOf(Error)
      expect(error.message).toBe(text)
    })
})
