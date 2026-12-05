export type FactorValue = number | string | boolean;
type FactorChanges = Record<string, FactorValue | null>;

export type FactorParameter = {
  name: string;
  type: 'integer' | 'number' | 'boolean' | 'string';
  default?: FactorValue;
  minimum?: number;
  maximum?: number;
  description: string;
  choices?: string[];
  path: string;
};

export type FactorDefinition = {
  id: string;
  name: string;
  version?: string;
  parameters?: FactorParameter[];
  data_requirements?: { source: string; timeframe?: string; fields: string[] }[];
};

export type FactorPolicy = {
  index: number;
  name: string;
  definition: FactorDefinition;
  values: Record<string, FactorValue>;
};

export type FactorDraft = { path: string; policies: FactorPolicy[]; config?: string };
export type FactorEdit = { definition: string } | { index: number; changes: FactorChanges };

export function factorChanges(policy: FactorPolicy, fields: FormData, edited?: ReadonlySet<string>): FactorChanges | null {
  const changes: [string, FactorValue | null][] = [];
  for (const parameter of policy.definition.parameters ?? []) {
    const { name, type, minimum, maximum, choices } = parameter;
    if (!edited?.has(name)) continue;
    const current = policy.values[name] ?? parameter.default;
    const field = fields.get(name);
    let value: FactorValue;
    if (type === 'boolean') {
      value = fields.has(name);
    } else {
      if (typeof field !== 'string') continue;
      if (type === 'string') {
        if (field === '' && parameter.default === undefined) {
          if (current !== undefined) changes.push([name, null]);
          continue;
        }
        if (choices?.length && !choices.includes(field)) return null;
        value = field;
      } else {
        if (!field.trim() && current === undefined) continue;
        value = Number(field);
        if (!field.trim() || !Number.isFinite(value) || (type === 'integer' && !Number.isSafeInteger(value))
          || (minimum !== undefined && value < minimum) || (maximum !== undefined && value > maximum)) return null;
      }
    }
    if (value !== current) changes.push([name, value]);
  }
  return Object.fromEntries(changes);
}

export function currentFactorDraft(data: unknown, requested: number, current: number, paths: string[], editing = false): FactorDraft | null {
  if (requested !== current || !data || typeof data !== 'object') return null;
  const draft = data as Partial<FactorDraft>;
  return typeof draft.path === 'string' && (draft.path === '@config.yml' || paths.includes(draft.path))
    && Array.isArray(draft.policies)
    && (!editing || typeof draft.config === 'string') ? draft as FactorDraft : null;
}
