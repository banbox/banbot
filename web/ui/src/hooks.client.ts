import * as m from '$lib/paraglide/messages.js';
import { chunkRecovery } from '$lib/chunk-recovery';
import { modals } from '$lib/stores/modals';

const recover = chunkRecovery({
	ask: () => modals.confirm(m.ux14_chunk_reload()),
	reload: () => location.reload(),
	storage: () => sessionStorage
});

// vite raises this when a dynamic import or one of its preloads fails. The event is not cancelled, so the
// failed navigation still ends the way it did.
window.addEventListener('vite:preloadError', () => void recover());
