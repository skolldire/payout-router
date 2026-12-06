// Package fakepsp implements the reference PSP contract and fault scenarios.
package fakepsp

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/skolldire/payout-router/fakepsp/internal/domain/payout"
	"github.com/skolldire/payout-router/fakepsp/internal/protocol"
)

type record struct {
	Execution
	Key         string
	Fingerprint string
	Outcome     protocol.Outcome
	Visible     time.Time
	Hidden      bool
}

type Execution struct {
	Tenant   string `json:"tenant"`
	PayoutID string `json:"payout_id"`
}

type Snapshot struct {
	Submissions map[string]int `json:"submissions"`
	Executions  []Execution    `json:"executions"`
}

type Server struct {
	mu          sync.Mutex
	records     map[string]record
	submissions map[string]int
	executions  []Execution
	provider    string
	visibility  time.Duration
	journal     *os.File
	failed      bool
}

func New(provider string, visibility time.Duration) *Server {
	return &Server{provider: provider, visibility: visibility, records: map[string]record{}, submissions: map[string]int{}}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /submit", s.submit)
	mux.HandleFunc("GET /status/{key}", s.lookup)
	mux.HandleFunc("POST /reconcile/{key}", s.lookup)
	mux.HandleFunc("GET /audit", s.audit)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/audit" && r.Header.Get("X-Provider") != s.provider {
			http.Error(w, "provider identity mismatch", http.StatusMisdirectedRequest)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (s *Server) submit(w http.ResponseWriter, r *http.Request) {
	var request Request
	r.Body = http.MaxBytesReader(w, r.Body, 8192)
	if json.NewDecoder(r.Body).Decode(&request) != nil || request.Key == "" || request.Key != r.Header.Get("Idempotency-Key") ||
		request.Money.Validate() != nil {
		http.Error(w, "invalid request", 400)
		return
	}
	s.mu.Lock()
	if s.failed {
		s.mu.Unlock()
		http.Error(w, "provider journal unavailable", 503)
		return
	}
	logical := request.Tenant + "/" + request.ID
	s.submissions[logical]++
	hit := s.submissions[logical]
	item, exists := s.records[request.Key]
	if exists {
		s.mu.Unlock()
		if item.Fingerprint != request.Fingerprint() {
			http.Error(w, "key conflict", 409)
			return
		}
		if item.Outcome == protocol.Absent {
			s.replyRecord(w, fromRequest(request, protocol.Rejected, time.Time{}))
			return
		}
		s.replyRecord(w, item)
		return
	}
	now := time.Now()
	if !now.Before(request.ExpiresAt) {
		s.mu.Unlock()
		s.replyRecord(w, fromRequest(request, protocol.Retryable, time.Time{}))
		return
	}
	scenario, _, _ := strings.Cut(request.Reference, ":")
	if ((s.provider == "psp-a" && (scenario == "failover" || scenario == "failover-c")) || (s.provider == "psp-b" && scenario == "failover-c")) ||
		(s.provider == "psp-a" && scenario == "retry" && hit == 1) ||
		(s.provider == "psp-a" && scenario == "retry-budget") {
		s.mu.Unlock()
		w.Header().Set("Retry-After", "0")
		if scenario == "retry" {
			w.Header().Set("Retry-After", "1")
		}
		if scenario == "retry-budget" {
			w.Header().Set("Retry-After", "60")
		}
		s.replyRecord(w, fromRequest(request, protocol.Retryable, time.Time{}))
		return
	}
	item = fromRequest(request, protocol.Succeeded, now)
	switch scenario {
	case "reject":
		item.Outcome = protocol.Rejected
	case "pending":
		item.Outcome = protocol.Pending
		item.Visible = now.Add(s.visibility)
	case "unknown":
		item.Outcome = protocol.Pending
		item.Visible = now.Add(24 * time.Hour)
	case "ambiguous":
		item.Visible = now.Add(s.visibility)
		item.Hidden = true
	case "absent":
		if s.provider == "psp-a" {
			s.mu.Unlock()
			w.Header().Set("Retry-After", "1")
			http.Error(w, "incomplete reply", 503)
			return
		}
	}
	if !s.save(item) {
		s.mu.Unlock()
		http.Error(w, "provider journal unavailable", 503)
		return
	}
	s.mu.Unlock()
	if scenario == "ambiguous" {
		w.Header().Set("Retry-After", "1")
		if hijacker, ok := w.(http.Hijacker); ok {
			conn, buf, err := hijacker.Hijack()
			if err == nil {
				_, _ = buf.WriteString("HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nContent-Length: 128\r\n\r\n{")
				_ = buf.Flush()
				_ = conn.Close()
				return
			}
		}
		http.Error(w, "incomplete reply", 503)
		return
	}
	s.replyRecord(w, item)
}

func (s *Server) lookup(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	s.mu.Lock()
	if s.failed {
		s.mu.Unlock()
		http.Error(w, "provider journal unavailable", 503)
		return
	}
	item, ok := s.records[key]
	if ok && time.Now().Before(item.Visible) && item.Hidden {
		s.mu.Unlock()
		respond(w, 404, Reply{Provider: payout.Provider(s.provider), Key: key, Outcome: protocol.EarlyAbsent})
		return
	}
	if ok && item.Outcome == protocol.Pending && !time.Now().Before(item.Visible) {
		item.Outcome = protocol.Succeeded
		if !s.save(item) {
			s.mu.Unlock()
			http.Error(w, "provider journal unavailable", 503)
			return
		}
	}
	if !ok && r.Method == http.MethodPost {
		fingerprint := r.Header.Get("X-Request-Fingerprint")
		if len(fingerprint) != 64 {
			s.mu.Unlock()
			http.Error(w, "invalid fingerprint", 400)
			return
		}
		item = record{Key: key, Fingerprint: fingerprint, Outcome: protocol.Absent}
		if !s.save(item) {
			s.mu.Unlock()
			http.Error(w, "provider journal unavailable", 503)
			return
		}
		ok = true
	}
	s.mu.Unlock()
	if !ok {
		respond(w, 404, Reply{Provider: payout.Provider(s.provider), Key: key, Outcome: protocol.EarlyAbsent})
		return
	}
	s.replyRecord(w, item)
}

func fromRequest(req Request, outcome protocol.Outcome, visible time.Time) record {
	return record{Execution: Execution{req.Tenant, req.ID}, Key: req.Key, Fingerprint: req.Fingerprint(), Outcome: outcome, Visible: visible}
}

func (s *Server) replyRecord(w http.ResponseWriter, item record) {
	status := map[protocol.Outcome]int{protocol.Succeeded: 200, protocol.Pending: 202, protocol.Retryable: 429, protocol.Rejected: 422, protocol.Absent: 404}[item.Outcome]
	respond(w, status, Reply{Provider: payout.Provider(s.provider), Key: item.Key, Fingerprint: item.Fingerprint, Outcome: item.Outcome})
}

func (s *Server) audit(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	respond(w, 200, Snapshot{s.submissions, s.executions})
}

func respond(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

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
	Provider    payout.Provider  `json:"provider"`
	Key         string           `json:"key"`
	Fingerprint string           `json:"fingerprint"`
	Outcome     protocol.Outcome `json:"outcome"`
}

func (r Request) Fingerprint() string {
	r.ExpiresAt = time.Time{}
	fp, _ := protocol.Fingerprint(r)
	return fp
}
