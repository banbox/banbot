export const configFields = ['display_timezone', 'show_lang_code'] as const;
export type ConfigField = (typeof configFields)[number];
export type ConfigValues = Record<ConfigField, string>;

export interface ConfigDiff {
  field: ConfigField;
  before: string;
  after: string;
}

export function configAccountIdentity(account: { url: string; account: string; token: string }) {
  return JSON.stringify([account.url, account.account, account.token]);
}

export function configChanges(draft: ConfigValues, base: ConfigValues): Partial<ConfigValues> {
  const changes: Partial<ConfigValues> = {};
  for (const field of configFields) {
    const value = draft[field].trim();
    if (value !== base[field]) changes[field] = value;
  }
  return changes;
}

export function discardConfigPreview(status: number) {
  return [400, 401, 403, 409, 422].includes(status);
}
