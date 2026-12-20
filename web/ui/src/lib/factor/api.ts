import { getApi, postApi, type ApiResult } from '$lib/netio';
import * as m from '$lib/paraglide/messages.js';
import { cursorOffset, offsetCursor } from '$lib/cursor';
import type { Analysis } from './analysis';
import type { ArtifactKind, ArtifactPage, Draft, Run } from './workbench';

export type Validation = Partial<
	Record<
		| 'hash'
		| 'timeframe'
		| 'schema_version'
		| 'code_version'
		| 'inputs'
		| 'outputs'
		| 'nodes'
		| 'warmup'
		| 'retention'
		| 'combine'
		| 'mode'
		| 'code_version',
		unknown
	>
>;

function data<T>(result: ApiResult): T {
	if (result.code !== 200) {
		throw new Error(result.msg || m.u5_factor_request_failed());
	}
	return result as unknown as T;
}

export async function factorDraft(
	config: string,
	patch?: { index: number; changes: Record<string, string | null> }
) {
	return data<Draft>(await postApi('/dev/factor_draft', { config, ...patch }));
}

export async function validateFactor(spec: string) {
	return data<Validation>(await postApi('/dev/factor_validate', { spec }));
}

export async function researchEnabled() {
	return data<{ enabled: boolean }>(await getApi('/dev/factor_research')).enabled;
}

export async function startResearch(config: string) {
	return data<Run>(await postApi('/dev/factor_research', { config }));
}

export async function researchStatus(id: string) {
	return data<Run>(await getApi('/dev/factor_research/id', { id }));
}

export async function researchArtifact(id: string, kind: ArtifactKind, offset: number) {
	const page = data<{ items: unknown[]; next_cursor?: string }>(
		await getApi('/dev/factor_research/artifact', { id, kind, cursor: offsetCursor(offset) })
	);
	return { rows: page.items, next: cursorOffset(page.next_cursor) } as ArtifactPage;
}

export async function researchAnalysis(id: string) {
	return data<Analysis>(await getApi('/dev/factor_research/analysis', { id }));
}
