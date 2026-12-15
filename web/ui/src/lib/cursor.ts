// List operations page with opaque cursors. Position cursors encode a decimal offset as unpadded base64url,
// so a view that jumps to page N can address it directly.
export function offsetCursor(offset: number): string {
	return offset > 0
		? btoa(String(offset)).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '')
		: '';
}

export function cursorOffset(cursor?: string): number | undefined {
	if (!cursor) return undefined;
	return Number(atob(cursor.replace(/-/g, '+').replace(/_/g, '/')));
}
