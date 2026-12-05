package psphttp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/skolldire/go-engine/httpclient"
	"github.com/skolldire/go-engine/resilience"
	"github.com/skolldire/payout-router/reconciler/internal/app"
	"github.com/skolldire/payout-router/reconciler/internal/domain/payout"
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
	clients    map[payout.Provider]*httpclient.Client
	timeout    time.Duration
	visibility time.Duration
}

func NewGateway(urls map[payout.Provider]string, conns int, timeout, visibility time.Duration) (*Gateway, error) {
	g := &Gateway{clients: make(map[payout.Provider]*httpclient.Client, len(urls)), timeout: timeout, visibility: visibility}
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

func (g *Gateway) Lookup(ctx context.Context, c app.Claim) app.Evidence {
	request := makeRequest(c.Payout, c.Attempt.Key)
	confirm := !c.AttemptStarted.IsZero() && time.Since(c.AttemptStarted) >= g.visibility
	path := "/status/" + c.Attempt.Key
	method := http.MethodGet
	if confirm {
		path = "/reconcile/" + c.Attempt.Key
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, path, nil)
	if err == nil && confirm {
		req.Header.Set("X-Request-Fingerprint", request.Fingerprint())
	}
	if err != nil {
		return app.Evidence{Outcome: app.Ambiguous, TechnicalFailure: true, Err: err}
	}
	cfg := resilience.DefaultConfig()
	cfg.TotalTimeout = g.timeout
	cfg.AttemptTimeout = g.timeout
	cfg.Retry.MaxRetries = 0
	lookup, err := resilience.Wrap(func(ctx context.Context) (app.Evidence, error) {
		result := g.call(ctx, c.Attempt.Provider, req, request)
		return result, result.Err
	}, cfg, resilience.Dependencies{})
	if err != nil {
		return app.Evidence{Outcome: app.Ambiguous, Err: err}
	}
	result, err := lookup(ctx)
	if err != nil {
		result.Outcome = app.Ambiguous
		result.Err = err
	}
	if result.Outcome == app.Absent && !confirm {
		result.Outcome = app.EarlyAbsent
	}
	return result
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
