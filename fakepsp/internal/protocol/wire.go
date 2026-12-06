package protocol

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

type Outcome string

const (
	Retryable   Outcome = "retryable_not_executed"
	Ambiguous   Outcome = "ambiguous"
	Pending     Outcome = "pending"
	Rejected    Outcome = "definitive_rejection"
	Succeeded   Outcome = "succeeded"
	Absent      Outcome = "confirmed_absent"
	EarlyAbsent Outcome = "early_not_found"
)

func Fingerprint(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}
