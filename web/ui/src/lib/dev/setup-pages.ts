/** Developer pages whose APIs exist on a setup-only server (configuration and AI client connection). */
const setupPages = ['/', '/setting', '/ai'];

/** `path` is the address without its locale prefix. */
export function worksDuringSetup(path: string): boolean {
	return setupPages.includes(path.replace(/(.)\/+$/, '$1'));
}
