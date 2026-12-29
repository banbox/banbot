export type DistortionWarning = {
	code: string;
	severity: 'high' | 'medium' | 'low';
	message: string;
	messageZh?: string;
	suggest?: Record<string, string>;
};

/** The report's distortion warnings, without the advice ones that the advice block shows. */
export function distortionWarnings(warnings: unknown): DistortionWarning[] {
	if (!Array.isArray(warnings)) return [];
	return warnings.filter(
		(w): w is DistortionWarning =>
			typeof w?.code === 'string' && typeof w.message === 'string' && !w.code.startsWith('ADVICE_')
	);
}
