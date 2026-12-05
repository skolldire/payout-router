package payout

// State is the terminal or uncertain state carried by a payout event.
type State string

const (
	Unknown   State = "unknown"
	Succeeded State = "succeeded"
	Failed    State = "failed"
)
