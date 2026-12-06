// 向 messages/zh-CN.json 与 messages/en-US.json 追加一条文案：
//   node scripts/add-msg.mjs <key> "<中文>" "<English>"
// 已存在的 key 不会被覆盖。用目录锁串行化并发写入。
import { mkdirSync, readFileSync, rmdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const [key, zh, en] = process.argv.slice(2);
if (!key || zh === undefined || en === undefined || !/^[a-z][a-z0-9_]*$/.test(key)) {
  console.error('usage: node scripts/add-msg.mjs <snake_case_key> "<zh>" "<en>"');
  process.exit(2);
}
const dir = join(dirname(fileURLToPath(import.meta.url)), '..', 'messages');
const lock = join(dir, '.add-msg.lock');
const sleep = ms => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
for (let i = 0; ; i++) {
  try { mkdirSync(lock); break; } catch (e) {
    if (i > 600) throw new Error('messages lock timeout');
    sleep(50);
  }
}
try {
  for (const [file, text] of [['zh-CN.json', zh], ['en-US.json', en]]) {
    const path = join(dir, file);
    const raw = readFileSync(path, 'utf8');
    if (key in JSON.parse(raw)) { console.log(`${file}: ${key} exists, kept`); continue; }
    const end = raw.lastIndexOf('}');
    const head = raw.slice(0, end).replace(/\s+$/, '');
    writeFileSync(path, `${head},\n  ${JSON.stringify(key)}: ${JSON.stringify(text)}\n}\n`);
    console.log(`${file}: + ${key}`);
  }
} finally { rmdirSync(lock); }
