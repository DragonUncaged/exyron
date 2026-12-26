// Makes every file that is derived from spec/. Run `pnpm spec` after an edit in spec/src, spec/sql or spec/VERSION.
//
// spec/src/<name>.lua becomes spec/lua/<name>.lua: a line `-- @include <piece>` is replaced by the text of
// spec/src/shared/<piece>.lua, and lines that start with `---` are notes, which are left out.
import { readFileSync, readdirSync, realpathSync, writeFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'

const root = new URL('../', import.meta.url)
const read = path => readFileSync(new URL(path, root), 'utf8')

const join = path => read(path)
  .replace(/^---.*\n/gm, '')
  .replace(/-- @include ([\w-]+)/g, (_, piece) => join(`spec/src/shared/${piece}.lua`))

const literal = text => '`' + text.replace(/[\\`]|\$\{/g, '\\$&') + '`'
const header = from => `// Made by spec/build.mjs from ${from}. Do not edit it here: edit the source and run \`pnpm spec\`.\n`

/** The text of each derived file, by its path from the root of the repository. */
export function build() {
  const files = {}
  const [major, minor] = read('spec/VERSION').trim().split('.')
  const version = `/** The version of the storage format this package reads and writes, from spec/VERSION. */\nexport const FORMAT = { major: ${major}, minor: ${minor} }\n`
  const scripts = readdirSync(new URL('spec/src/', root)).filter(file => file.endsWith('.lua')).sort()
    .map(file => [file.slice(0, -4), join(`spec/src/${file}`)])
  for (const [name, text] of scripts) files[`spec/lua/${name}.lua`] = text
  files['packages/backend-redis/src/scripts.ts'] = header('spec/src') + version
    + `export const SCRIPTS = {\n${scripts.map(([name, text]) => `  ${name}: ${literal(text)},\n`).join('')}}\n`
  for (const store of ['postgres', 'sqlite']) {
    files[`packages/backend-${store}/src/schema.ts`] = header(`spec/sql/${store}.sql`) + version
      + `export const SCHEMA_SQL = ${literal(read(`spec/sql/${store}.sql`))}\n`
  }
  return files
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  for (const [path, text] of Object.entries(build())) writeFileSync(new URL(path, root), text)
}
