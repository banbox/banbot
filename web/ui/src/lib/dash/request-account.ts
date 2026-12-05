type RequestAccount = { url: string; account: string; token: string };

export function dashboardUser(token: string) {
  // The server authenticates the ticket. This claim is for display and client-side gating.
  try {
    const payload = token.split('.')[1].replace(/-/g, '+').replace(/_/g, '/');
    const bytes = Uint8Array.from(atob(payload), (character) => character.charCodeAt(0));
    const user = JSON.parse(new TextDecoder().decode(bytes)).user;
    return typeof user === 'string' ? user : '';
  } catch {
    return '';
  }
}

export function canResumeAccountRequest(readOnly: boolean, pending: RequestAccount, selected: RequestAccount) {
  // An initial dashboard read can wait for the saved selection to load.
  if (readOnly && !pending.url && !pending.account && !pending.token) {
    return Boolean(selected.url && selected.account && selected.token);
  }
  return pending.url === selected.url && pending.account === selected.account && pending.token === selected.token;
}
