package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"restoreclock/evidence"
	"restoreclock/planner"
	"restoreclock/scope"
	"restoreclock/source"
)

type HTTP struct {
	O       *Orchestrator
	MaxBody int64
}

func (h *HTTP) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", h.health)
	mux.HandleFunc("/v1/registry", h.registry)
	mux.HandleFunc("/v1/evidence", h.evidence)
	mux.HandleFunc("/v1/closures", h.closures)
	mux.HandleFunc("/v1/closures/", h.closure)
	mux.HandleFunc("/v1/plans", h.plans)
	mux.HandleFunc("/v1/plans/", h.plan)
	mux.HandleFunc("/v1/runs", h.runs)
	mux.HandleFunc("/v1/runs/", h.run)
	return requestID(mux)
}

func (h *HTTP) health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		method(w)
		return
	}
	writeJSON(w, 200, map[string]string{"status": "ok"})
}

func (h *HTTP) registry(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		reg, err := h.O.Registry.Load()
		respond(w, reg, err)
	case http.MethodPut:
		var req struct {
			Expected uint64          `json:"expected"`
			Registry source.Registry `json:"registry"`
		}
		if !h.decode(w, r, &req) {
			return
		}
		err := h.O.Registry.Put(req.Expected, req.Registry)
		respond(w, req.Registry, err)
	default:
		method(w)
	}
}

func (h *HTTP) evidence(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		method(w)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		problem(w, 400, "idempotency_key", "Idempotency-Key is required")
		return
	}
	var req struct {
		Expected uint64                     `json:"expected"`
		Evidence evidence.ComponentEvidence `json:"evidence"`
	}
	if !h.decode(w, r, &req) {
		return
	}
	body, err := CanonicalRequest(req)
	if err != nil {
		problem(w, 400, "request", err.Error())
		return
	}
	identity, err := req.Evidence.Identity()
	if err != nil {
		problem(w, 400, "evidence", err.Error())
		return
	}
	receipt, reused, err := h.O.Receipts.LookupOrPut("evidence:"+key, body, identity, time.Now().UTC())
	if err != nil {
		respond(w, nil, err)
		return
	}
	if !reused {
		err = h.O.Evidence.Put(req.Expected, req.Evidence)
	}
	respond(w, map[string]any{"receipt": receipt, "reused": reused}, err)
}

func (h *HTTP) closures(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		method(w)
		return
	}
	var req struct {
		Components []string `json:"components"`
	}
	if !h.decode(w, r, &req) {
		return
	}
	c, err := h.O.CreateClosure(req.Components)
	respond(w, c, err)
}

func (h *HTTP) closure(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		method(w)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/v1/closures/")
	c, err := h.O.GetClosure(id)
	respond(w, c, err)
}

func (h *HTTP) plans(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		method(w)
		return
	}
	// The body is optional: a bare POST keeps the legacy whole-registry
	// behaviour, while {"scope_id": ...} confines planning to a frozen closure.
	var req struct {
		ScopeID string `json:"scope_id"`
	}
	if r.Body != nil {
		dec := json.NewDecoder(io.LimitReader(r.Body, h.bodyLimit()))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			problem(w, 400, "json", err.Error())
			return
		}
	}
	p, err := h.O.CreatePlan(req.ScopeID)
	respond(w, p, err)
}
func (h *HTTP) plan(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		method(w)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/v1/plans/")
	p, err := h.O.Plans.Get(id)
	respond(w, p, err)
}

func (h *HTTP) runs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		method(w)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		problem(w, 400, "idempotency_key", "Idempotency-Key is required")
		return
	}
	var req struct {
		PlanID string `json:"plan_id"`
	}
	if !h.decode(w, r, &req) {
		return
	}
	body, _ := CanonicalRequest(req)
	run, err := h.O.StartRun(r.Context(), req.PlanID, key, body)
	respond(w, run, err)
}

func (h *HTTP) run(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/v1/runs/")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		problem(w, 404, "not_found", "run id missing")
		return
	}
	id := parts[0]
	if len(parts) == 1 && r.Method == http.MethodGet {
		run, err := h.O.Runs.Journal.Load(id)
		respond(w, run, err)
		return
	}
	if len(parts) == 2 && parts[1] == "resume" && r.Method == http.MethodPost {
		run, err := h.O.ResumeRun(r.Context(), id)
		respond(w, run, err)
		return
	}
	if len(parts) == 2 && parts[1] == "verify" && r.Method == http.MethodPost {
		report, err := h.O.VerifyRun(r.Context(), id)
		respond(w, report, err)
		return
	}
	method(w)
}

func (h *HTTP) decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(io.LimitReader(r.Body, h.bodyLimit()))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		problem(w, 400, "json", err.Error())
		return false
	}
	return true
}

func (h *HTTP) bodyLimit() int64 {
	if h.MaxBody <= 0 {
		return 4 << 20
	}
	return h.MaxBody
}

func respond(w http.ResponseWriter, v any, err error) {
	if err == nil {
		writeJSON(w, 200, v)
		return
	}
	var noCut *planner.NoCommonCut
	switch {
	case errors.As(err, &noCut):
		writeJSON(w, 422, map[string]any{"error": "no_common_cut", "reasons": noCut.Reasons})
	case errors.Is(err, ErrIdempotencyConflict), errors.Is(err, source.ErrGenerationConflict), errors.Is(err, evidence.ErrRevisionConflict):
		problem(w, 409, "conflict", err.Error())
	case errors.Is(err, scope.ErrEmptyRequest):
		problem(w, 400, "empty_scope", err.Error())
	case os.IsNotExist(err):
		problem(w, 404, "not_found", err.Error())
	default:
		problem(w, 400, "request_failed", err.Error())
	}
}
func method(w http.ResponseWriter) { problem(w, 405, "method_not_allowed", "method not allowed") }
func problem(w http.ResponseWriter, status int, code, detail string) {
	writeJSONStatus(w, status, map[string]string{"error": code, "detail": detail})
}
func writeJSON(w http.ResponseWriter, status int, v any) { writeJSONStatus(w, status, v) }
func writeJSONStatus(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if id == "" {
			id = fmt.Sprintf("rc-%d", time.Now().UnixNano())
		}
		w.Header().Set("X-Request-ID", id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey{}, id)))
	})
}

type requestIDKey struct{}
