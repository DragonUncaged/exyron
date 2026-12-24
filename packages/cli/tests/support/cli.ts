import { run } from '../../src/index.js'

export interface Result {
  code: number
  stdout: string
  stderr: string
}

/** Run one command line in this process and collect what it printed. */
export async function cli(args: string[], env: NodeJS.ProcessEnv = {}): Promise<Result> {
  let stdout = ''
  let stderr = ''
  const code = await run(args, {
    stdout: text => { stdout += text },
    stderr: text => { stderr += text },
    env,
  })
  return { code, stdout, stderr }
}

/** The cells of a printed table: one array for each line, split where the columns are. */
export function cells(text: string): string[][] {
  return text.split('\n').filter(line => line !== '').map(line => line.trim().split(/\s{2,}/))
}
