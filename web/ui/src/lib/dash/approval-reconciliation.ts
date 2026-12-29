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

/**
 * An administrator may still reject a pending request while approvals are blocked (kill switch or marker file),
 * when approving is refused. `can_verify` is the server's flag for "administrator of this account".
 */
export function canRejectApproval(
	list: { can_approve?: boolean; can_verify?: boolean } | undefined,
	status: string | undefined,
	user: string | undefined,
	applicant: string | undefined
) {
	return (
		(list?.can_approve === true || list?.can_verify === true) &&
		status === 'pending' &&
		!!user &&
		user !== applicant
	);
}
