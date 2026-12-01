import tailwindcss from "@tailwindcss/vite";
import { paraglideVitePlugin } from '@inlang/paraglide-js'
import adapter from '@sveltejs/adapter-static';
import { sveltekit } from '@sveltejs/kit/vite';
import { vitePreprocess } from '@sveltejs/vite-plugin-svelte';
import { defineConfig } from 'vite';

export default defineConfig({
	plugins: [
		tailwindcss(),
		paraglideVitePlugin({
			project: './project.inlang',
			outdir: './src/lib/paraglide',
			strategy: ['url', 'cookie', 'baseLocale'],
			urlPatterns: [
				{
					pattern: "/:path(.*)?",
					localized: [
						["zh-CN", "/zh-CN/:path(.*)?"],
						["en-US", "/en-US/:path(.*)?"],
					],
				},
			],
		}),
		sveltekit({
			adapter: adapter({ pages: 'dist', assets: 'dist' }),
			alias: { $lib: 'src/lib' },
			preprocess: vitePreprocess(),
			compilerOptions: {
				warningFilter: (warning) => !warning.filename?.includes('node_modules') && !warning.code.startsWith('a11y')
			},
			version: { pollInterval: 0 }
		})
	],
	resolve: {
    alias: {
      '@': '/src',
			'klinecharts': 'klinecharts/dist/index.esm.js'
		}
	},
	optimizeDeps: {
		exclude: ["codemirror", "@codemirror/lang-go"],
	}
});
