export type ApprovalReconciliation = {
	conclusion: 'executed' | 'not_executed' | 'needs_review';
	checked_at_ms: number;
	source: 'remote_idempotency' | 'remote_audit' | 'order_manager' | 'insufficient_evidence';
	verified_by?: string;
	verified_at_ms?: number;
};

export function canVerifyApproval(
	canVerify: boolean | undefined,
	reconciliation?: ApprovalReconciliation
) {
	return (
		canVerify === true &&
		reconciliation?.conclusion === 'needs_review' &&
		!reconciliation.verified_by &&
		!reconciliation.verified_at_ms
	);
}
