// Runs one command line through the built tool and lets the process end by itself, which it
// does only if the tool left no connection and no timer behind. Then reports the exit code
// and which storage drivers the process loaded.
import { createRequire } from 'node:module'
import { run } from '../../dist/index.js'

const exitCode = await run(process.argv.slice(2))
const loaded = Object.keys(createRequire(import.meta.url).cache)
const drivers = ['better-sqlite3', 'ioredis', 'pg'].filter(name => loaded.some(file => file.includes(`/node_modules/${name}/`)))
process.stderr.write(`probe ${JSON.stringify({ exitCode, drivers })}\n`)
