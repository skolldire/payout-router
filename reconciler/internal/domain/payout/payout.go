package payout

type Money struct {
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}

type State string

const (
	Queued       State = "queued"
	Dispatching  State = "dispatching"
	Pending      State = "pending"
	Unknown      State = "unknown"
	Succeeded    State = "succeeded"
	Failed       State = "failed"
	ManualReview State = "manual_review"
)

type AttemptState string

const (
	PossiblySent     AttemptState = "possibly_sent"
	NotExecuted      AttemptState = "not_executed"
	AttemptPending   AttemptState = "pending"
	AttemptUnknown   AttemptState = "unknown"
	Rejected         AttemptState = "rejected"
	AttemptSucceeded AttemptState = "succeeded"
)

type Provider string

type Payout struct {
	ID      string `json:"id"`
	Tenant  string `json:"-"`
	BatchID string `json:"batch_id,omitempty"`
	Money
	Recipient string `json:"-"`
	Reference string `json:"reference"`
	State     State  `json:"state"`
}

type Attempt struct {
	ID       int64        `json:"id"`
	Provider Provider     `json:"provider"`
	State    AttemptState `json:"state"`
	Key      string       `json:"-"`
}
