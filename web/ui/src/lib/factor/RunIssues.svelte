<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { fmtDateStr } from '$lib/dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import { Notice } from '$lib/ui';
	import type { RunProblems } from './problems';

	// Problems a factor run reported: typed issues and the decisions without a complete input snapshot.
	let { problems }: { problems: RunProblems } = $props();

	const time = (ms: number) => fmtDateStr(ms, 'YYYY-MM-DD HH:mm', $displayTimezone);
</script>

{#each problems.issues as issue, i (i)}
	<Notice tone={issue.severity === 'error' ? 'error' : 'warn'}>
		<span class="font-mono text-xs">{issue.code}</span>
		{issue.message}
	</Notice>
{/each}
{#each problems.incomplete as run, i (i)}
	<div class="flex flex-col gap-2">
		<Notice tone={run.decisions ? 'warn' : 'error'}>
			{m.fa_incomplete_summary({
				strategy: run.strategy_id || m.fa_unnamed_strategy(),
				incomplete: run.incomplete,
				total: run.incomplete + run.decisions
			})}
			{m.fa_incomplete_hint()}
		</Notice>
		{#if run.streams.length}
			<div
				class="mx-4 max-h-64 max-w-full overflow-auto rounded border border-base-300"
				tabindex="0"
				role="region"
				aria-label={m.fa_incomplete_streams()}
			>
				<table class="table table-xs table-pin-rows">
					<thead>
						<tr>
							<th>SID</th><th>{m.fa_incomplete_stream()}</th>
							<th class="num">{m.fa_incomplete_missing()}</th>
							<th class="num">{m.fa_incomplete_invalid()}</th>
							<th>{m.fa_incomplete_window()}</th><th>{m.fa_incomplete_example()}</th>
						</tr>
					</thead>
					<tbody>
						{#each run.streams as s (`${s.sid}/${s.source}/${s.timeframe}`)}
							<tr>
								<td>{s.sid}</td>
								<td class="whitespace-nowrap">{s.source} {s.timeframe}</td>
								<td class="num">{s.missing}</td>
								<td class="num">{s.invalid}</td>
								<td class="whitespace-nowrap">{time(s.first_grid_ms)} – {time(s.last_grid_ms)}</td>
								<td class="whitespace-nowrap">
									{#if s.want_event_ms}
										{m.fa_incomplete_found({
											found: time(s.found_event_ms ?? 0),
											want: time(s.want_event_ms)
										})}
									{:else}-{/if}
								</td>
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
		{/if}
	</div>
{/each}
