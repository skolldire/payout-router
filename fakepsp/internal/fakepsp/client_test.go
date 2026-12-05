package fakepsp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/skolldire/payout-router/fakepsp/internal/domain/payout"
	"github.com/skolldire/payout-router/fakepsp/internal/protocol"
)

type testCommand struct {
	Provider payout.Provider
	Key      string
	Payout   payout.Payout
}
type testClaim struct {
	Payout         payout.Payout
	Attempt        payout.Attempt
	AttemptStarted time.Time
}
type testGateway struct {
	providers  map[payout.Provider]string
	client     http.Client
	visibility time.Duration
}

func newTestGateway(urls map[payout.Provider]string, _ int, timeout, visibility time.Duration) (*testGateway, error) {
	return &testGateway{providers: urls, client: http.Client{Timeout: timeout}, visibility: visibility}, nil
}
func (g *testGateway) Close() { g.client.CloseIdleConnections() }
func (g *testGateway) Submit(ctx context.Context, c testCommand) Reply {
	r := testRequest(c.Payout, c.Key)
	r.ExpiresAt = time.Now().Add(time.Second)
	return g.call(ctx, c.Provider, http.MethodPost, "/submit", r)
}
func (g *testGateway) Lookup(ctx context.Context, c testClaim) Reply {
	if time.Since(c.AttemptStarted) >= g.visibility {
		return g.call(ctx, c.Attempt.Provider, http.MethodPost, "/reconcile/"+c.Attempt.Key, testRequest(c.Payout, c.Attempt.Key))
	}
	return g.call(ctx, c.Attempt.Provider, http.MethodGet, "/status/"+c.Attempt.Key, testRequest(c.Payout, c.Attempt.Key))
}
func testRequest(p payout.Payout, key string) Request {
	return Request{Tenant: p.Tenant, ID: p.ID, Key: key, Money: p.Money, Recipient: p.Recipient, Reference: p.Reference}
}
func (g *testGateway) call(ctx context.Context, p payout.Provider, method, path string, r Request) Reply {
	b, _ := json.Marshal(r)
	req, err := http.NewRequestWithContext(ctx, method, g.providers[p]+path, bytes.NewReader(b))
	if err != nil {
		return Reply{Outcome: protocol.Ambiguous}
	}
	req.Header.Set("X-Provider", string(p))
	req.Header.Set("Idempotency-Key", r.Key)
	req.Header.Set("X-Request-Fingerprint", r.Fingerprint())
	resp, err := g.client.Do(req)
	if err != nil {
		return Reply{Outcome: protocol.Ambiguous}
	}
	defer resp.Body.Close()
	var out Reply
	if json.NewDecoder(resp.Body).Decode(&out) != nil {
		return Reply{Outcome: protocol.Ambiguous}
	}
	return out
}
