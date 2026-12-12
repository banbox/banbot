module.exports = {
	content: ['./src/**/*.{html,svelte,js,ts}'],
	// eslint-disable-next-line @typescript-eslint/no-require-imports -- CommonJS config file
	plugins: [require('daisyui')],
	daisyui: {
		themes: true
	}
};
