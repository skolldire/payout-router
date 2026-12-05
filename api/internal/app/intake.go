package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/skolldire/payout-router/api/internal/domain/ledger"
	"github.com/skolldire/payout-router/api/internal/domain/payout"
)

const MaxBatch = 100

var (
	ErrInvalid             = errors.New("invalid request")
	ErrConflict            = errors.New("idempotency conflict")
	ErrFunds               = errors.New("insufficient funds")
	ErrNotFound            = errors.New("not found")
	ErrAcceptanceUncertain = errors.New("acceptance outcome unknown")
	ErrStale               = errors.New("claim lost")
	tenantPattern          = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
)

type Order struct {
	Key string `json:"idempotency_key,omitempty"`
	payout.Money
	Recipient string `json:"recipient"`
	Reference string `json:"reference"`
}

type Acceptance struct {
	Tenant, Key string
	Batch       bool
	Orders      []Order
}

type Receipt struct {
	Status int
	Body   []byte
}

type PayoutView struct {
	payout.Payout
	Attempts    []payout.Attempt `json:"attempts"`
	Entries     []ledger.Entry   `json:"entries"`
	NextAttempt int64            `json:"next_attempt,omitempty"`
}

type IntakeStore interface {
	Accept(context.Context, Acceptance) (Receipt, error)
}

type Queries interface {
	Payout(context.Context, string, string, int64) (PayoutView, error)
	Batch(context.Context, string, string) (payout.PayoutBatch, error)
}

func ValidTenant(tenant string) bool { return tenantPattern.MatchString(tenant) }

func validField(value string, limit int) bool {
	return len(value) <= limit && strings.TrimSpace(value) != "" && !strings.ContainsRune(value, 0) && utf8.ValidString(value)
}

func (a Acceptance) Validate() error {
	if !ValidTenant(a.Tenant) || !validField(a.Key, 128) || len(a.Orders) == 0 ||
		len(a.Orders) > MaxBatch || (!a.Batch && len(a.Orders) != 1) {
		return ErrInvalid
	}
	seen := make(map[string]struct{}, len(a.Orders))
	for _, o := range a.Orders {
		if o.Money.Validate() != nil || !validField(o.Recipient, 512) || !validField(o.Reference, 128) {
			return ErrInvalid
		}
		if a.Batch {
			if !validField(o.Key, 128) {
				return ErrInvalid
			}
			if _, exists := seen[o.Key]; exists {
				return ErrInvalid
			}
			seen[o.Key] = struct{}{}
		} else if o.Key != "" {
			return ErrInvalid
		}
	}
	return nil
}

func Identity(parts ...string) string {
	raw, _ := json.Marshal(parts)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func Fingerprint(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}
