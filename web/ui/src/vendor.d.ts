declare module 'papaparse' {
  const Papa: {
    parse(file: File, options: {
      skipEmptyLines?: boolean | 'greedy';
      complete(result: { data: string[][] }): void;
    }): void;
  };
  export default Papa;
}

declare module 'async_hooks' {
  export class AsyncLocalStorage<T> {
    getStore(): T | undefined;
    run<R>(store: T, callback: () => R): R;
  }
}
