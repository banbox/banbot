// 内置工作量证明验证码：纯 JS SHA-256 与求解器，不依赖 crypto.subtle（明文 HTTP 下不可用），不依赖任何第三方库。
// 协议：找整数 n in [0, maxnumber]，使 hex(sha256(salt + String(n))) === challenge。
// 本文件不引用浏览器全局的顶层状态，可直接用 node --test 运行。

export interface PowChallenge {
  algorithm: 'SHA-256';
  challenge: string;
  maxnumber: number;
  salt: string;
  signature: string;
}

/** 单次求解上限，防止服务端给出过大的 maxnumber 把浏览器拖死 */
export const POW_MAX_NUMBER_CAP = 20_000_000;

/** 校验并规范化 /api/captcha_challenge 的应答；格式不对返回 null。 */
export function parseChallenge(raw: unknown): PowChallenge | null {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null;
  const r = raw as Record<string, unknown>;
  const { algorithm, challenge, salt, signature } = r;
  const max = typeof r.maxnumber === 'number' ? r.maxnumber : Number.NaN;
  if (algorithm !== 'SHA-256') return null;
  if (typeof challenge !== 'string' || !/^[0-9a-f]{64}$/.test(challenge)) return null;
  if (typeof salt !== 'string' || !salt || typeof signature !== 'string' || !signature) return null;
  if (!Number.isInteger(max) || max < 0 || max > POW_MAX_NUMBER_CAP) return null;
  return { algorithm, challenge, maxnumber: max, salt, signature };
}

/** 从 salt（`<hex>?expires=<unix秒>&`）解析过期时间（unix 秒）；缺失或非法返回 null。 */
export function parseExpires(salt: unknown): number | null {
  if (typeof salt !== 'string') return null;
  const q = salt.indexOf('?');
  if (q < 0) return null;
  for (const part of salt.slice(q + 1).split('&')) {
    const m = /^expires=(\d{1,12})$/.exec(part);
    if (!m) continue;
    const n = Number(m[1]);
    return n > 0 ? n : null;
  }
  return null;
}

export type PowPhase = 'fetching' | 'solving' | 'ready' | 'failed' | 'limited';

/** 提前失效的时间：challenge 过期前 10 秒 token 就不再可用 */
export const POW_EXPIRY_MARGIN_MS = 10_000;
/** salt 里没有可信过期时间时，按服务端默认有效期 120 秒估算 */
export const POW_DEFAULT_LIFETIME_MS = 120_000;

/**
 * token 在本机时钟上的失效时刻（毫秒时间戳，已扣除提前量）。
 * expires 来自服务端时钟：与本机相差过大（剩余不在 20 秒到 10 分钟之间）时视为时钟不一致，
 * 改按取到 challenge 的时刻加默认有效期估算，避免无限重取。
 */
export function localExpiry(salt: string, fetchedAt: number): number {
  const exp = parseExpires(salt);
  const remaining = exp === null ? Number.NaN : exp * 1000 - fetchedAt;
  const at = remaining >= 20_000 && remaining <= 600_000 ? exp! * 1000 : fetchedAt + POW_DEFAULT_LIFETIME_MS;
  return at - POW_EXPIRY_MARGIN_MS;
}

/** 标准 base64（含填充）( JSON {algorithm, challenge, number, salt, signature} )，对 UTF-8 编码，非 ASCII 安全。 */
export function encodePowToken(ch: PowChallenge, number: number): string {
  const json = JSON.stringify({
    algorithm: ch.algorithm,
    challenge: ch.challenge,
    number,
    salt: ch.salt,
    signature: ch.signature,
  });
  const bytes = new TextEncoder().encode(json);
  let bin = '';
  for (let i = 0; i < bytes.length; i += 0x8000) bin += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(bin);
}

/** encodePowToken 的逆运算（测试与调试用）；格式错误返回 null。 */
export function decodePowToken(token: string): (Omit<PowChallenge, 'maxnumber'> & { number: number }) | null {
  try {
    const bin = atob(token);
    const bytes = Uint8Array.from(bin, (c) => c.charCodeAt(0));
    const data = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
    return data && typeof data === 'object' ? data : null;
  } catch {
    return null;
  }
}

/**
 * SHA-256 内核。必须自包含（不引用模块级变量），因为 Worker 用 `powKernel.toString()` 内联同一份源码。
 * search 对 `salt + 十进制数字` 做哈希：salt 的整块部分只算一次（中间状态），数字用进位计数器原地递增，
 * 每次迭代只重算被改动的消息字，避免分配字符串。
 */
function powKernel() {
  const K = new Int32Array([
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
  ]);
  const IV = new Int32Array([0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19]);
  const W = new Int32Array(64);

  /** 压缩一个 64 字节块：状态 s 与消息字 src[off..off+16) 得到新状态写入 out（out 可与 s 相同） */
  function compress(s: Int32Array, src: Int32Array, off: number, out: Int32Array) {
    let i = 0;
    for (; i < 16; i++) W[i] = src[off + i];
    for (; i < 64; i++) {
      const x = W[i - 15], y = W[i - 2];
      W[i] =
        (((y >>> 17) | (y << 15)) ^ ((y >>> 19) | (y << 13)) ^ (y >>> 10)) + W[i - 7] +
        (((x >>> 7) | (x << 25)) ^ ((x >>> 18) | (x << 14)) ^ (x >>> 3)) + W[i - 16] | 0;
    }
    let a = s[0], b = s[1], c = s[2], d = s[3], e = s[4], f = s[5], g = s[6], h = s[7];
    for (i = 0; i < 64; i++) {
      const t1 = (h + (((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7))) + ((e & f) ^ (~e & g)) + K[i] + W[i]) | 0;
      const t2 = ((((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10))) + ((a & b) ^ (a & c) ^ (b & c))) | 0;
      h = g; g = f; f = e; e = (d + t1) | 0; d = c; c = b; b = a; a = (t1 + t2) | 0;
    }
    out[0] = s[0] + a | 0; out[1] = s[1] + b | 0; out[2] = s[2] + c | 0; out[3] = s[3] + d | 0;
    out[4] = s[4] + e | 0; out[5] = s[5] + f | 0; out[6] = s[6] + g | 0; out[7] = s[7] + h | 0;
  }

  /** 字节按大端读成消息字：words[wi] 取自 bytes[4wi..4wi+4) */
  function pack(bytes: Uint8Array, words: Int32Array, from: number, to: number) {
    for (let w = from; w <= to; w++) {
      const p = w << 2;
      words[w] = (bytes[p] << 24) | (bytes[p + 1] << 16) | (bytes[p + 2] << 8) | bytes[p + 3];
    }
  }

  /** 填充：在 bytes[len] 放 0x80，末 8 字节写入总位数（msgLen 为整条消息字节数） */
  function pad(bytes: Uint8Array, len: number, blocks: number, msgLen: number) {
    bytes[len] = 0x80;
    const end = blocks * 64;
    const bits = msgLen * 8;
    const hi = Math.floor(bits / 4294967296);
    const lo = bits >>> 0;
    bytes[end - 8] = hi >>> 24; bytes[end - 7] = hi >>> 16; bytes[end - 6] = hi >>> 8; bytes[end - 5] = hi;
    bytes[end - 4] = lo >>> 24; bytes[end - 3] = lo >>> 16; bytes[end - 2] = lo >>> 8; bytes[end - 1] = lo;
  }

  /** 通用 SHA-256（测试用，也可作校验） */
  function sha256(data: Uint8Array): Uint8Array {
    const len = data.length;
    const blocks = ((len + 8) >> 6) + 1;
    const bytes = new Uint8Array(blocks * 64);
    bytes.set(data);
    pad(bytes, len, blocks, len);
    const words = new Int32Array(blocks * 16);
    pack(bytes, words, 0, blocks * 16 - 1);
    const st = new Int32Array(IV);
    for (let b = 0; b < blocks; b++) compress(st, words, b * 16, st);
    const out = new Uint8Array(32);
    for (let i = 0; i < 8; i++) {
      out[i * 4] = st[i] >>> 24; out[i * 4 + 1] = st[i] >>> 16; out[i * 4 + 2] = st[i] >>> 8; out[i * 4 + 3] = st[i];
    }
    return out;
  }

  /** 64 位小写 hex 转 8 个大端字；格式错误返回 null */
  function target(hex: string): Int32Array | null {
    if (!/^[0-9a-f]{64}$/.test(hex)) return null;
    const t = new Int32Array(8);
    for (let i = 0; i < 8; i++) t[i] = parseInt(hex.slice(i * 8, i * 8 + 8), 16) | 0;
    return t;
  }

  /** 在 [from, to] 内搜索使 sha256(salt + String(n)) 等于 tgt 的 n；没有返回 -1 */
  function search(salt: Uint8Array, tgt: Int32Array, from: number, to: number): number {
    const sl = salt.length;
    const fullBlocks = (sl / 64) | 0;
    const rem = sl - fullBlocks * 64;
    const saltWords = new Int32Array(fullBlocks * 16);
    if (fullBlocks) pack(salt, saltWords, 0, fullBlocks * 16 - 1);
    const mid = new Int32Array(IV);
    for (let b = 0; b < fullBlocks; b++) compress(mid, saltWords, b * 16, mid);

    const buf = new Uint8Array(128);
    const T = new Int32Array(32);
    const H1 = new Int32Array(8);
    const H = new Int32Array(8);
    let n = from, d = 0, blocks = 1;

    function setup() {
      const text = String(n);
      d = text.length;
      const total = rem + d;
      blocks = ((total + 8) >> 6) + 1;
      buf.fill(0);
      for (let i = 0; i < rem; i++) buf[i] = salt[fullBlocks * 64 + i];
      for (let i = 0; i < d; i++) buf[rem + i] = text.charCodeAt(i);
      pad(buf, total, blocks, sl + d);
      pack(buf, T, 0, blocks * 16 - 1);
    }
    setup();
    const t0 = tgt[0], t1 = tgt[1], t2 = tgt[2], t3 = tgt[3], t4 = tgt[4], t5 = tgt[5], t6 = tgt[6], t7 = tgt[7];

    for (;;) {
      if (blocks === 1) compress(mid, T, 0, H);
      else { compress(mid, T, 0, H1); compress(H1, T, 16, H); }
      if (H[0] === t0 && H[1] === t1 && H[2] === t2 && H[3] === t3 && H[4] === t4 && H[5] === t5 && H[6] === t6 && H[7] === t7) return n;
      if (n >= to) return -1;
      n++;
      // 十进制进位计数器：末位加一，遇 9 进位；全为 9 时位数增加，重建模板
      let j = rem + d - 1;
      while (j >= rem && buf[j] === 57) { buf[j] = 48; j--; }
      if (j < rem) { setup(); continue; }
      buf[j]++;
      pack(buf, T, j >> 2, (rem + d - 1) >> 2);
    }
  }

  return { sha256, target, search };
}

const kernel = powKernel();

/** SHA-256 的 hex 输出（小写） */
export function sha256Hex(text: string | Uint8Array): string {
  const data = typeof text === 'string' ? new TextEncoder().encode(text) : text;
  return Array.from(kernel.sha256(data), (b) => b.toString(16).padStart(2, '0')).join('');
}

/** 同步在 [from, to] 内求解；找到返回 n，没有返回 null。供测试与主线程回退使用。 */
export function solveSync(ch: PowChallenge, from = 0, to = ch.maxnumber): number | null {
  const tgt = kernel.target(ch.challenge);
  if (!tgt) return null;
  const n = kernel.search(new TextEncoder().encode(ch.salt), tgt, from, Math.min(to, ch.maxnumber));
  return n < 0 ? null : n;
}

export interface PowSolver {
  /** 找到返回 n；被取消返回 undefined；范围内没有解返回 null；失败抛错 */
  done: Promise<number | null | undefined>;
  cancel: () => void;
  /** 实际使用的运行方式，便于调试与测试 */
  mode: () => 'worker' | 'main';
}

export const powWorkerSource = () => `
const k = (${powKernel.toString()})();
onmessage = (ev) => {
  const { salt, challenge, max } = ev.data;
  const tgt = k.target(challenge);
  const bytes = new TextEncoder().encode(salt);
  if (!tgt) { postMessage({ t: 'none' }); return; }
  const CHUNK = 50000;
  let pos = 0, last = 0;
  postMessage({ t: 'p', done: 0 });
  while (pos <= max) {
    const end = Math.min(pos + CHUNK - 1, max);
    const n = k.search(bytes, tgt, pos, end);
    if (n >= 0) { postMessage({ t: 'found', n }); return; }
    pos = end + 1;
    const now = Date.now();
    if (now - last >= 40) { last = now; postMessage({ t: 'p', done: pos }); }
  }
  postMessage({ t: 'none' });
};`;

function startWorker(ch: PowChallenge, onProgress: (done: number) => void): { done: Promise<number | null | undefined>; cancel: () => void } | null {
  if (typeof Worker === 'undefined' || typeof Blob === 'undefined' || typeof URL === 'undefined' || !URL.createObjectURL) return null;
  let url = '';
  let worker: Worker;
  try {
    url = URL.createObjectURL(new Blob([powWorkerSource()], { type: 'text/javascript' }));
    worker = new Worker(url);
  } catch {
    if (url) URL.revokeObjectURL(url);
    return null;
  }
  let settle: (v: number | null | undefined) => void = () => {};
  let fail: (e: unknown) => void = () => {};
  const done = new Promise<number | null | undefined>((res, rej) => { settle = res; fail = rej; });
  let finished = false;
  let heard = false;
  const finish = () => {
    finished = true;
    clearTimeout(watchdog);
    worker.terminate();
    URL.revokeObjectURL(url);
  };
  // CSP 阻止 Worker 时有的浏览器只触发 error，有的静默：2 秒内没有任何消息就判定不可用
  const watchdog = setTimeout(() => { if (!finished && !heard) { finish(); fail(new Error('worker silent')); } }, 2000);
  worker.onmessage = (ev: MessageEvent) => {
    heard = true;
    const d = ev.data as { t: string; n?: number; done?: number };
    if (d.t === 'p') onProgress(d.done ?? 0);
    else if (d.t === 'found') { finish(); settle(d.n ?? null); }
    else if (d.t === 'none') { finish(); settle(null); }
  };
  worker.onerror = (ev) => { if (finished) return; ev.preventDefault?.(); finish(); fail(new Error('worker error')); };
  worker.postMessage({ salt: ch.salt, challenge: ch.challenge, max: ch.maxnumber });
  return { done, cancel: () => { if (!finished) { finish(); settle(undefined); } } };
}

function startMainThread(ch: PowChallenge, onProgress: (done: number) => void): { done: Promise<number | null | undefined>; cancel: () => void } {
  let cancelled = false;
  const tgt = kernel.target(ch.challenge);
  const salt = new TextEncoder().encode(ch.salt);
  const done = (async (): Promise<number | null | undefined> => {
    if (!tgt) return null;
    let pos = 0;
    let chunk = 4000;
    while (pos <= ch.maxnumber) {
      if (cancelled) return undefined;
      const t0 = performance.now();
      const end = Math.min(pos + chunk - 1, ch.maxnumber);
      const n = kernel.search(salt, tgt, pos, end);
      if (n >= 0) return n;
      pos = end + 1;
      onProgress(pos);
      const ms = Math.max(1, performance.now() - t0);
      // 每片约 30ms：让出事件循环，界面不会被卡住
      chunk = Math.min(500000, Math.max(1000, Math.round((chunk * 30) / ms)));
      await new Promise<void>((r) => setTimeout(r, 0));
    }
    return null;
  })();
  return { done, cancel: () => { cancelled = true; } };
}

/** 开始求解：优先用内联 Worker，创建失败或 Worker 无响应时回退到主线程分片。 */
export function startSolve(ch: PowChallenge, onProgress: (done: number) => void): PowSolver {
  let mode: 'worker' | 'main' = 'worker';
  let cancelled = false;
  let active: { cancel: () => void } | null = null;
  const run = async (): Promise<number | null | undefined> => {
    const w = startWorker(ch, onProgress);
    if (w) {
      active = w;
      try {
        return await w.done;
      } catch {
        if (cancelled) return undefined;
      }
    }
    if (cancelled) return undefined;
    mode = 'main';
    const m = startMainThread(ch, onProgress);
    active = m;
    return m.done;
  };
  return {
    done: run(),
    cancel: () => { cancelled = true; active?.cancel(); },
    mode: () => mode,
  };
}
