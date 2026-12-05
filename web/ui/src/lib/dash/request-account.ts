type RequestAccount = { url: string; account: string; token: string };

export function canResumeAccountRequest(readOnly: boolean, pending: RequestAccount, selected: RequestAccount) {
  // An initial dashboard read can wait for the saved selection to load.
  if (readOnly && !pending.url && !pending.account && !pending.token) {
    return Boolean(selected.url && selected.account && selected.token);
  }
  return pending.url === selected.url && pending.account === selected.account && pending.token === selected.token;
}
