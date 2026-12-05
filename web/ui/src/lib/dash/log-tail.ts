export interface LogSlice {
  start: number;
  text: string;
}

// Preserve older pages when the latest tail overlaps the same file contents.
export function mergeLogTail(previous: LogSlice, latest: LogSlice): LogSlice {
  if (previous.start < 0 || latest.start <= previous.start) return latest;
  const encoder = new TextEncoder();
  const before = encoder.encode(previous.text);
  const after = encoder.encode(latest.text);
  const offset = latest.start - previous.start;
  if (offset >= before.length) return latest;
  const overlap = before.subarray(offset);
  if (overlap.length > after.length || !overlap.every((byte, i) => byte === after[i])) return latest;
  const prefix = new TextDecoder('utf-8', { ignoreBOM: true }).decode(before.subarray(0, offset));
  return { start: previous.start, text: prefix + latest.text };
}
