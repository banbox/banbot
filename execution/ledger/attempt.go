package ledger

type AttemptKind string

const (
	SubmitAttempt   AttemptKind = "Submit"
	CancelAttempt   AttemptKind = "Cancel"
	RecoveryAttempt AttemptKind = "Recovery"
)

type AttemptPhase string

const (
	AttemptStarted  AttemptPhase = "Started"
	AttemptResult   AttemptPhase = "Result"
	AttemptImported AttemptPhase = "Imported" // the complete retained v1/v2 row, including its last result
)

// OrderAttempt is immutable audit evidence. Started commits before transport;
// each observed result appends a separate event without rewriting that intent.
type OrderAttempt struct {
	OrderID    string
	Number     int64
	Kind       AttemptKind
	Generation uint64
	AtMS       int64
	Phase      AttemptPhase
	Result     string
}
