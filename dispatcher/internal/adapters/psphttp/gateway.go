package psphttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/skolldire/go-engine/httpclient"
	"github.com/skolldire/payout-router/dispatcher/internal/app"
	"github.com/skolldire/payout-router/dispatcher/internal/domain/payout"
)

type Request struct {
	Tenant string `json:"tenant"`
	ID     string `json:"payout_id"`
	Key    string `json:"key"`
	payout.Money
	Recipient string    `json:"recipient"`
	Reference string    `json:"reference"`
	ExpiresAt time.Time `json:"expires_at"`
}

type Reply struct {
	Provider    payout.Provider `json:"provider"`
	Key         string          `json:"key"`
	Fingerprint string          `json:"fingerprint"`
	Outcome     app.Outcome     `json:"outcome"`
}

func (r Request) Fingerprint() string {
	r.ExpiresAt = time.Time{}
	fp, _ := app.Fingerprint(r)
	return fp
}

type Gateway struct {
	clients map[payout.Provider]*httpclient.Client
	timeout time.Duration
}

func NewGateway(urls map[payout.Provider]string, conns int, timeout time.Duration) (*Gateway, error) {
	g := &Gateway{clients: make(map[payout.Provider]*httpclient.Client, len(urls)), timeout: timeout}
	for provider, base := range urls {
		cfg := httpclient.DefaultConfig()
		cfg.BaseURL = base
		cfg.RequestTimeout = timeout
		cfg.MaxResponseBytes = 8192
		cfg.Transport.MaxConnsPerHost = conns
		cfg.Transport.ConnectTimeout = timeout
		cfg.Transport.ResponseHeaderTimeout = timeout
		client, err := httpclient.New(cfg, httpclient.Dependencies{})
		if err != nil {
			g.Close()
			return nil, err
		}
		g.clients[provider] = client
	}
	return g, nil
}

func (g *Gateway) Close() {
	for _, client := range g.clients {
		client.CloseIdleConnections()
	}
}

func makeRequest(p payout.Payout, key string) Request {
	return Request{Tenant: p.Tenant, ID: p.ID, Key: key, Money: p.Money, Recipient: p.Recipient, Reference: p.Reference}
}

func (g *Gateway) Submit(ctx context.Context, cmd app.SubmitCommand) app.Evidence {
	request := makeRequest(cmd.Payout, cmd.Key)
	request.ExpiresAt = time.Now().Add(g.timeout)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(request.ExpiresAt) {
		request.ExpiresAt = deadline
	}
	body, err := json.Marshal(request)
	if err != nil {
		return app.Evidence{Err: err}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "/submit", bytes.NewReader(body))
	if err != nil {
		return app.Evidence{Err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", cmd.Key)
	// A non-empty body with no GetBody prevents transport replay of this POST.
	req.GetBody = nil
	return g.call(ctx, cmd.Provider, req, request)
}

func (g *Gateway) call(ctx context.Context, p payout.Provider, req *http.Request, want Request) app.Evidence {
	req.Header.Set("X-Provider", string(p))
	client := g.clients[p]
	if client == nil {
		return app.Evidence{Outcome: app.Ambiguous, Err: errors.New("original provider is not configured")}
	}
	resp, err := client.Do(ctx, req)
	if err != nil {
		return app.Evidence{Outcome: app.Ambiguous, TechnicalFailure: true, Err: errors.Join(err, context.Cause(ctx))}
	}
	defer resp.Body.Close()
	decoder := json.NewDecoder(resp.Body)
	var reply Reply
	if err := decoder.Decode(&reply); err != nil {
		return app.Evidence{Outcome: app.Ambiguous, TechnicalFailure: true, Err: err}
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return app.Evidence{Outcome: app.Ambiguous, TechnicalFailure: true, Err: errors.New("invalid provider response framing")}
	}
	if reply.Key != want.Key || reply.Provider != p {
		return app.Evidence{Outcome: app.Ambiguous, TechnicalFailure: true, Err: errors.New("provider identity or key mismatch")}
	}
	if resp.StatusCode == http.StatusNotFound && reply.Outcome == app.EarlyAbsent {
		return app.Evidence{Outcome: reply.Outcome}
	}
	if reply.Fingerprint != want.Fingerprint() {
		return app.Evidence{Outcome: app.Ambiguous, TechnicalFailure: true, Err: errors.New("provider did not confirm the request fingerprint")}
	}
	switch {
	case reply.Outcome == app.Retryable && req.URL.Path == "/submit" && (resp.StatusCode == 429 || resp.StatusCode == 503):
		delay, ok := retryAfter(resp.Header.Get("Retry-After"), time.Now())
		return app.Evidence{Outcome: app.Retryable, RetryAfter: delay, DelaySet: ok, TechnicalFailure: resp.StatusCode == 503}
	case reply.Outcome == app.Absent && req.Method == http.MethodPost && resp.StatusCode == 404:
		return app.Evidence{Outcome: app.Absent}
	case reply.Outcome == app.Succeeded && resp.StatusCode == 200:
		return app.Evidence{Outcome: app.Succeeded}
	case reply.Outcome == app.Pending && resp.StatusCode == 202:
		return app.Evidence{Outcome: app.Pending}
	case reply.Outcome == app.Rejected && resp.StatusCode == 422:
		return app.Evidence{Outcome: app.Rejected}
	default:
		return app.Evidence{Outcome: app.Ambiguous, TechnicalFailure: true, Err: errors.New("provider outcome is unconfirmed")}
	}
}

func retryAfter(value string, now time.Time) (time.Duration, bool) {
	if value == "" {
		return 0, false
	}
	digits := true
	for _, c := range value {
		if c < '0' || c > '9' {
			digits = false
			break
		}
	}
	if digits {
		seconds, err := strconv.ParseUint(value, 10, 64)
		if err != nil || seconds > uint64(math.MaxInt64/int64(time.Second)) {
			return time.Duration(math.MaxInt64), true
		}
		return time.Duration(seconds) * time.Second, true
	}
	date, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}
	return max(0, date.Sub(now)), true
}
