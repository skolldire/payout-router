package fakepsp

import (
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/skolldire/payout-router/fakepsp/internal/domain/payout"
	"github.com/skolldire/payout-router/fakepsp/internal/protocol"
)

func TestProviderRestartPreservesAmbiguousExecution(t *testing.T) {
	path := filepath.Join(t.TempDir(), "psp.jsonl")
	command := testCommand{Provider: "psp-a", Key: "stable",
		Payout: payout.Payout{Tenant: "demo", ID: "payout", Reference: "ambiguous:restart",
			Recipient: "fake", Money: payout.Money{Amount: 50, Currency: "USD"}}}
	open := func() (*Server, *httptest.Server, *testGateway) {
		t.Helper()
		provider, err := Open("psp-a", 0, path)
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(provider.Handler())
		t.Cleanup(server.Close)
		gateway, err := newTestGateway(map[payout.Provider]string{"psp-a": server.URL}, 2, time.Second, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(gateway.Close)
		return provider, server, gateway
	}
	first, server, gateway := open()
	if got := gateway.Submit(t.Context(), command); got.Outcome != protocol.Ambiguous {
		t.Fatalf("first response: %+v", got)
	}
	server.Close()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, server, gateway := open()
	defer restarted.Close()
	defer server.Close()
	claim := testClaim{Payout: command.Payout, Attempt: payout.Attempt{Provider: command.Provider, Key: command.Key}, AttemptStarted: time.Now()}
	if got := gateway.Lookup(t.Context(), claim); got.Outcome != protocol.Succeeded {
		t.Fatalf("durable execution: %+v", got)
	}
	if got := gateway.Submit(t.Context(), command); got.Outcome != protocol.Succeeded {
		t.Fatalf("provider replay: %+v", got)
	}
	restarted.mu.Lock()
	defer restarted.mu.Unlock()
	if len(restarted.executions) != 1 {
		t.Fatalf("recorded executions: %d", len(restarted.executions))
	}
}

func TestConfirmedAbsenceFencesLateSubmissionAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "psp.jsonl")
	cmd := testCommand{Provider: "psp-a", Key: "stable",
		Payout: payout.Payout{Tenant: "demo", ID: "payout", Recipient: "fake", Money: payout.Money{Amount: 50, Currency: "USD"}}}
	open := func() (*Server, *httptest.Server, *testGateway) {
		t.Helper()
		p, err := Open("psp-a", 0, path)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(p.Handler())
		g, err := newTestGateway(map[payout.Provider]string{"psp-a": srv.URL}, 2, time.Second, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { srv.Close(); g.Close(); _ = p.Close() })
		return p, srv, g
	}
	p, srv, g := open()
	claim := testClaim{Payout: cmd.Payout, Attempt: payout.Attempt{Provider: cmd.Provider, Key: cmd.Key}, AttemptStarted: time.Now()}
	if got := g.Lookup(t.Context(), claim); got.Outcome != protocol.EarlyAbsent {
		t.Fatalf("early lookup: %+v", got)
	}
	claim.AttemptStarted = time.Now().Add(-3 * time.Second)
	if got := g.Lookup(t.Context(), claim); got.Outcome != protocol.Absent {
		t.Fatalf("confirmed lookup: %+v", got)
	}
	srv.Close()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p, _, g = open()
	if got := g.Submit(t.Context(), cmd); got.Outcome != protocol.Rejected {
		t.Fatalf("late submission: %+v", got)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.executions) != 0 {
		t.Fatal("the fenced order executed")
	}
}

func TestMisdirectedSubmissionDoesNotExecute(t *testing.T) {
	p := New("psp-b", 0)
	srv := httptest.NewServer(p.Handler())
	defer srv.Close()
	g, err := newTestGateway(map[payout.Provider]string{"psp-a": srv.URL}, 1, time.Second, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	cmd := testCommand{Provider: "psp-a", Key: "stable",
		Payout: payout.Payout{Tenant: "demo", ID: "payout", Recipient: "fake", Money: payout.Money{Amount: 50, Currency: "USD"}}}
	if got := g.Submit(t.Context(), cmd); got.Outcome != protocol.Ambiguous {
		t.Fatalf("misdirected submission: %+v", got)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.executions) != 0 {
		t.Fatal("the wrong provider executed the order")
	}
}

func TestJournalRejectsConcurrentOwner(t *testing.T) {
	path := filepath.Join(t.TempDir(), "psp.jsonl")
	first, err := Open("psp-a", 0, path)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if second, err := Open("psp-a", 0, path); err == nil {
		_ = second.Close()
		t.Fatal("a second simulator opened the same execution journal")
	}
}
