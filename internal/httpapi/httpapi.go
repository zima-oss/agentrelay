// Package httpapi exposes the relay over plain HTTP + JSON.
//
//	POST /v1/tasks             create and run a task (header Idempotency-Key optional)
//	GET  /v1/tasks             list tasks, newest first (limit, cursor, status)
//	GET  /v1/tasks/{id}        current state, rebuilt from events
//	GET  /v1/tasks/{id}/events raw event history
//	GET  /healthz              liveness
package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/relay"
	"github.com/zima-oss/agentrelay/internal/task"
)

// maxBodyBytes limits request bodies; a client cannot make us read 1 GB.
const maxBodyBytes = 1 << 20

type api struct {
	relay *relay.Relay
	log   *slog.Logger
}

// Register adds the API routes to mux.
//
// Since Go 1.22 the standard ServeMux matches methods and path wildcards
// ("GET /v1/tasks/{id}"), so no router library is needed.
func Register(mux *http.ServeMux, rel *relay.Relay, log *slog.Logger) {
	handlers := &api{relay: rel, log: log}
	mux.HandleFunc("POST /v1/tasks", handlers.submit)
	mux.HandleFunc("GET /v1/tasks", handlers.list)
	mux.HandleFunc("GET /v1/tasks/{id}", handlers.get)
	mux.HandleFunc("GET /v1/tasks/{id}/events", handlers.events)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
}

type submitBody struct {
	Calls []task.Call `json:"calls"`
}

func (a *api) submit(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var body submitBody
	if err := dec.Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "bad JSON body: "+err.Error())
		return
	}
	tsk, created, err := a.relay.Submit(r.Context(), relay.SubmitRequest{
		IdempotencyKey: r.Header.Get("Idempotency-Key"),
		Calls:          body.Calls,
	})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	// 202: accepted, not done; a worker runs it. Poll the Location.
	status := http.StatusOK // an earlier request with this key made it
	if created {
		status = http.StatusAccepted
	}
	w.Header().Set("Location", "/v1/tasks/"+tsk.ID)
	writeJSON(w, status, tsk)
}

func (a *api) get(w http.ResponseWriter, r *http.Request) {
	tsk, err := a.relay.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, tsk)
}

func (a *api) events(w http.ResponseWriter, r *http.Request) {
	recs, err := a.relay.Events(r.Context(), r.PathValue("id"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string][]eventstore.Record{"events": recs})
}

func (a *api) list(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	req := relay.ListRequest{Cursor: query.Get("cursor"), Status: task.Status(query.Get("status"))}
	if raw := query.Get("limit"); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil {
			a.fail(w, r, fmt.Errorf("%w: limit must be a number, got %q", task.ErrInvalidRequest, raw))
			return
		}
		req.Limit = limit
	}
	result, err := a.relay.List(r.Context(), req)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// fail maps domain errors to HTTP status codes. errors.Is walks the chain of
// wrapped errors (%w), so the relay can add context without hiding the cause.
func (a *api) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, task.ErrInvalidRequest):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, relay.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, relay.ErrIdempotencyMismatch):
		writeError(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, relay.ErrShuttingDown):
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, eventstore.ErrConflict):
		writeError(w, http.StatusConflict, "task is being changed by another runner; retry")
	default:
		// Internal details go to the log, not to the client.
		a.log.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body) // the status is already sent; nothing useful to do on error
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// statusRecorder remembers the status code a handler wrote, for the log.
type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (s *statusRecorder) WriteHeader(code int) {
	if !s.wroteHeader {
		s.status, s.wroteHeader = code, true
	}
	s.ResponseWriter.WriteHeader(code)
}

// Write without WriteHeader means an implicit 200; remember that too.
func (s *statusRecorder) Write(data []byte) (int, error) {
	s.wroteHeader = true
	return s.ResponseWriter.Write(data)
}

// Flush passes through, so streaming responses (MCP over SSE) still work
// behind the middleware. Embedding alone would hide the Flusher interface.
func (s *statusRecorder) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap lets http.ResponseController find the original writer.
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

// Middleware logs every request and turns a panic into a 500.
// It has the classic shape func(http.Handler) http.Handler.
func Middleware(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			defer func() {
				if panicValue := recover(); panicValue != nil {
					if err, ok := panicValue.(error); ok && errors.Is(err, http.ErrAbortHandler) { // the server's own "stop" signal
						panic(panicValue)
					}
					log.ErrorContext(r.Context(), "panic in handler", "panic", panicValue, "path", r.URL.Path)
					if !rec.wroteHeader { // else the client already has a status; too late
						writeError(rec, http.StatusInternalServerError, "internal error")
					} else {
						rec.status = http.StatusInternalServerError // for the log line
					}
				}
				log.InfoContext(r.Context(), "http request",
					"method", r.Method, "path", r.URL.Path, "status", rec.status,
					"duration_ms", time.Since(start).Milliseconds())
			}()
			next.ServeHTTP(rec, r)
		})
	}
}
