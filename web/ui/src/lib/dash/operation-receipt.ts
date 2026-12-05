type ReceiptScope = { url: string; account: string; token: string };

export function createReceiptSession() {
  let scope: ReceiptScope | undefined;
  let generation = 0;
  return {
    select(next?: ReceiptScope) {
      if (scope?.url === next?.url && scope?.account === next?.account && scope?.token === next?.token) return false;
      scope = next && { url: next.url, account: next.account, token: next.token };
      generation++;
      return true;
    },
    capture() {
      const started = generation;
      return () => generation === started;
    }
  };
}

interface OperationResult {
  code: number;
  idempotent?: unknown;
  closeNum?: unknown;
  failNum?: unknown;
  doneNum?: unknown;
  errMsg?: unknown;
}

export interface OperationReceipt {
  status: 'success' | 'warning' | 'error' | 'forbidden';
  replayed?: boolean;
  counts?: { close: number; fail: number; filled: number };
}

function count(value: unknown) {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

export function operationReceipt(result: OperationResult, closing = false): OperationReceipt {
  if (result.code !== 200) {
    return { status: result.code === 401 || result.code === 403 ? 'forbidden' : 'error' };
  }
  const replayed = result.idempotent === true;
  if (!closing) return { status: 'success', replayed };
  const counts = { close: count(result.closeNum), fail: count(result.failNum), filled: count(result.doneNum) };
  const failed = counts.fail > 0 || Boolean(result.errMsg);
  return { status: failed ? counts.close > 0 ? 'warning' : 'error' : 'success', replayed, counts };
}
