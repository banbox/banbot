// Mounts real advice components in happy-dom for node --test: vite bundles them for the browser, with the
// request module replaced by the test's own functions.
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { GlobalRegistrator } from '@happy-dom/global-registrator';
import { svelte, vitePreprocess } from '@sveltejs/vite-plugin-svelte';
import { build } from 'vite';

const here = fileURLToPath(new URL('.', import.meta.url));
const lib = join(here, '..');

// the calls of the requests module go to globalThis.__adviceApi
const apiStub = [
	'downloadExport',
	'getDecision',
	'getScore',
	'getStatus',
	'listDecisions',
	'pushPosture'
]
	.map((n) => `export const ${n} = (...args) => globalThis.__adviceApi.${n}(...args);`)
	.join('\n');

// SvelteKit modules that the shared UI index pulls in; none of them is used by these components
const appStub = `export const page = { url: new URL('http://localhost/') };
export const goto = () => {};
export const afterNavigate = () => {};
export const beforeNavigate = () => {};`;

/** names are components of this directory, or `Name: '$lib/...'` entries elsewhere. */
export async function loadComponents(names, others = {}) {
	const dir = mkdtempSync(join(here, '.tmp-mount-'));
	try {
		const entry = join(dir, 'entry.js');
		writeFileSync(
			entry,
			[
				"export { mount, unmount, flushSync } from 'svelte';",
				"export { modals } from '$lib/stores/modals';",
				...names.map((n) => `export { default as ${n} } from '$lib/advice/${n}.svelte';`),
				...Object.entries(others).map(([n, from]) => `export * as ${n} from '${from}';`)
			].join('\n')
		);
		await build({
			configFile: false,
			logLevel: 'error',
			plugins: [
				{
					name: 'advice-api-stub',
					enforce: 'pre',
					resolveId: (id) =>
						// the alias plugin rewrites $lib before this one sees the id
						id === './api' || id === join(lib, 'advice/api')
							? '\0advice-api'
							: id.startsWith('$app/')
								? '\0app'
								: null,
					load: (id) => (id === '\0advice-api' ? apiStub : id === '\0app' ? appStub : null)
				},
				svelte({ configFile: false, preprocess: vitePreprocess(), emitCss: false })
			],
			resolve: { alias: { $lib: lib }, conditions: ['browser'] },
			build: {
				outDir: join(dir, 'out'),
				minify: false,
				lib: { entry, formats: ['es'], fileName: () => 'bundle.mjs' }
			},
			define: { 'process.env.NODE_ENV': '"production"' }
		});
		if (!globalThis.window) GlobalRegistrator.register({ url: 'http://localhost/' });
		return await import(pathToFileURL(join(dir, 'out', 'bundle.mjs')).href);
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
}

/** Lets pending promises and effects run. */
export const settle = () => new Promise((resolve) => setTimeout(resolve, 20));
