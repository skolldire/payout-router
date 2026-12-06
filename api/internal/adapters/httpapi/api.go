package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/skolldire/go-engine/health"
	"github.com/skolldire/go-engine/router"
	routererrors "github.com/skolldire/go-engine/router/errors"
	"github.com/skolldire/go-engine/router/middleware"
	"github.com/skolldire/payout-router/api/internal/app"
)

const maxBody = 256 << 10

type API struct {
	intake   app.IntakeStore
	queries  app.Queries
	problems *routererrors.Responder
}

func New(intake app.IntakeStore, queries app.Queries, ready func(context.Context) error, allowedHosts ...string) (http.Handler, error) {
	p, err := routererrors.NewResponder(routererrors.DefaultConfig(), routererrors.Dependencies{Classify: problem, RequestID: func(ctx context.Context) string {
		id, _ := middleware.RequestIDFrom(ctx)
		return id
	}})
	if err != nil {
		return nil, err
	}
	a := API{intake, queries, p}
	mux, err := router.New(router.Config{AllowedHosts: allowedHosts})
	if err != nil {
		return nil, err
	}
	id, err := middleware.RequestID(middleware.RequestIDConfig{})
	if err != nil {
		return nil, err
	}
	recoverPanic, err := middleware.Recover(func(w http.ResponseWriter, r *http.Request, _ any) {
		a.fail(w, r, errors.New("handler panic"))
	})
	if err != nil {
		return nil, err
	}
	timeout, err := middleware.Timeout(8 * time.Second)
	if err != nil {
		return nil, err
	}
	body, err := middleware.LimitBody(maxBody)
	if err != nil {
		return nil, err
	}
	if err := mux.Use(id, recoverPanic, timeout, body); err != nil {
		return nil, err
	}
	registry, err := health.New(health.DefaultConfig())
	if err != nil {
		return nil, err
	}
	if err := registry.Register("postgres", health.CheckerFunc(ready)); err != nil {
		return nil, err
	}
	routes := []struct {
		method, path string
		handle       http.HandlerFunc
	}{
		{"POST", "/v1/payouts", func(w http.ResponseWriter, r *http.Request) { a.accept(w, r, false) }},
		{"POST", "/v1/payout-batches", func(w http.ResponseWriter, r *http.Request) { a.accept(w, r, true) }},
		{"GET", "/v1/payouts/{id}", a.payout},
		{"GET", "/v1/payout-batches/{id}", a.batch},
		{"GET", "/live", func(w http.ResponseWriter, r *http.Request) {
			if registry.Live() {
				w.WriteHeader(204)
			}
		}},
		{"GET", "/ready", func(w http.ResponseWriter, r *http.Request) {
			report, err := registry.Ready(r.Context())
			if err != nil {
				a.fail(w, r, err)
				return
			}
			reply(w, 200, report)
		}},
	}
	for _, route := range routes {
		if err := mux.Handle(route.method, "", route.path, route.handle); err != nil {
			return nil, err
		}
	}
	if err := mux.Freeze(); err != nil {
		return nil, err
	}
	return mux, nil
}

func (a API) accept(w http.ResponseWriter, r *http.Request, batch bool) {
	tenant := r.Header.Values("X-Tenant-ID")
	keys := r.Header.Values("Idempotency-Key")
	if len(tenant) != 1 || len(keys) != 1 || !app.ValidTenant(tenant[0]) {
		a.fail(w, r, app.ErrInvalid)
		return
	}
	accept := app.Acceptance{Tenant: tenant[0], Key: keys[0], Batch: batch}
	var err error
	if batch {
		var body struct {
			Payouts []app.Order `json:"payouts"`
		}
		err = decode(r, &body)
		accept.Orders = body.Payouts
	} else {
		var order app.Order
		err = decode(r, &order)
		accept.Orders = []app.Order{order}
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	receipt, err := a.intake.Accept(r.Context(), accept)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(receipt.Status)
	_, _ = w.Write(receipt.Body)
}

func decode(r *http.Request, target any) error {
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(target); err != nil {
		return errors.Join(app.ErrInvalid, err)
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.Join(app.ErrInvalid, err)
	}
	return nil
}

func (a API) payout(w http.ResponseWriter, r *http.Request) {
	tenant, id, ok := identity(r)
	if !ok {
		a.fail(w, r, app.ErrInvalid)
		return
	}
	var cursor int64
	if after := r.URL.Query().Get("after_attempt"); after != "" {
		var err error
		cursor, err = strconv.ParseInt(after, 10, 64)
		if err != nil || cursor < 0 {
			a.fail(w, r, app.ErrInvalid)
			return
		}
	}
	view, err := a.queries.Payout(r.Context(), tenant, id, cursor)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	reply(w, 200, view)
}

func (a API) batch(w http.ResponseWriter, r *http.Request) {
	tenant, id, ok := identity(r)
	if !ok {
		a.fail(w, r, app.ErrInvalid)
		return
	}
	view, err := a.queries.Batch(r.Context(), tenant, id)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	reply(w, 200, view)
}

func identity(r *http.Request) (string, string, bool) {
	tenant, id := r.Header.Get("X-Tenant-ID"), r.PathValue("id")
	return tenant, id, len(r.Header.Values("X-Tenant-ID")) == 1 && app.ValidTenant(tenant) && len(id) == 32
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func (a API) fail(w http.ResponseWriter, r *http.Request, err error) {
	_ = a.problems.Write(r.Context(), w, err)
}

func problem(err error) routererrors.Problem {
	var oversize *http.MaxBytesError
	status, code := 500, "internal_error"
	detail := ""
	switch {
	case errors.As(err, &oversize):
		status, code = 413, "body_too_large"
	case errors.Is(err, app.ErrAcceptanceUncertain):
		status, code = 503, "acceptance_outcome_unknown"
		detail = "Retry the request with the same Idempotency-Key."
	case errors.Is(err, app.ErrInvalid):
		status, code = 400, "invalid_request"
	case errors.Is(err, app.ErrConflict):
		status, code = 409, "idempotency_conflict"
	case errors.Is(err, app.ErrFunds):
		status, code = 422, "insufficient_funds"
	case errors.Is(err, app.ErrNotFound):
		status, code = 404, "not_found"
	case errors.Is(err, health.ErrNotReady):
		status, code = 503, "not_ready"
	case errors.Is(err, context.DeadlineExceeded):
		status, code = 503, "deadline_exceeded"
	}
	return routererrors.Problem{Status: status, Code: code, Title: http.StatusText(status), Details: detail}
}
