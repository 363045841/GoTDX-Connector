/** 从主仓共享 Schema 重新生成 Go 协议契约；禁止手改生成文件。 */
import { spawnSync } from 'node:child_process'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const generator = process.env.KMAP_PROTOCOL_GENERATOR ?? resolve(root, '..', 'kmap', 'protocol', 'generate.mjs')
const result = spawnSync(
  process.execPath,
  [
    generator,
    '--go-out',
    resolve(root, 'services', 'tdx-api', 'internal', 'protocol'),
    '--go-package',
    'protocol',
    ...process.argv.slice(2),
  ],
  { stdio: 'inherit' },
)
process.exit(result.status ?? 1)
