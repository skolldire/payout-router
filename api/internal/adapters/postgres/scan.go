package postgres

import (
	"github.com/skolldire/payout-router/api/internal/domain/payout"
)

const payoutFields = "p.tenant,p.id,COALESCE(p.batch_id,''),p.currency,p.amount,p.recipient,p.reference,p.state"

func payoutScan(p *payout.Payout) []any {
	return []any{&p.Tenant, &p.ID, &p.BatchID, &p.Currency, &p.Amount, &p.Recipient, &p.Reference, &p.State}
}
