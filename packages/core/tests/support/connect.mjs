// One of many processes that connect to the same store at the same moment:
// node connect.mjs <storage package's dist/index.js> <adapter class> <its options as JSON> <when, in ms>
const [module, adapterClass, opts, when] = process.argv.slice(2)
const adapter = new (await import(module))[adapterClass](JSON.parse(opts))
await new Promise(resolve => setTimeout(resolve, Number(when) - Date.now()))
await adapter.connect()
await adapter.disconnect()
