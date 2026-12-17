// Package mockwebhook implements the demo webhook receiver: it verifies
// HMAC-SHA256 signatures, can fail the first N requests and deduplicates
// effects by X-Event-Id.
package mockwebhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"
)

const maxBodyBytes = 1 << 20

// AcceptedDelivery is a successfully accepted webhook call.
type AcceptedDelivery struct {
	EventID    string    `json:"event_id"`
	EventType  string    `json:"event_type"`
	ReceivedAt time.Time `json:"received_at"`
}

// FailedCall is a simulated failure record.
type FailedCall struct {
	EventID    string    `json:"event_id"`
	ReceivedAt time.Time `json:"received_at"`
	Attempt    int       `json:"attempt"`
}

// Stats is the admin snapshot of the mock webhook.
type Stats struct {
	FailFirstN      int                `json:"fail_first_n"`
	FailRemaining   int                `json:"fail_remaining"`
	FailedCount     int                `json:"failed_count"`
	RejectedCount   int                `json:"rejected_count"`
	DeliveriesCount int                `json:"deliveries_count"`
	UniqueEffects   int                `json:"unique_effects"`
	Effects         map[string]int     `json:"effects"`
	Accepted        []AcceptedDelivery `json:"accepted"`
	Failed          []FailedCall       `json:"failed"`
}

// Server is the mock webhook HTTP handler.
type Server struct {
	secret string
	mux    *http.ServeMux

	mu            sync.Mutex
	failFirstN    int
	failedCount   int
	rejectedCount int
	failedCalls   []FailedCall
	accepted      []AcceptedDelivery
	effects       map[string]int
	uniqueEffects int
}

// New creates a mock webhook server.
func New(secret string, failFirstN int) *Server {
	if failFirstN < 0 {
		failFirstN = 0
	}
	s := &Server{
		secret:      secret,
		mux:         http.NewServeMux(),
		failFirstN:  failFirstN,
		effects:     make(map[string]int),
		accepted:    make([]AcceptedDelivery, 0),
		failedCalls: make([]FailedCall, 0),
	}
	s.mux.HandleFunc("POST /hook", s.handleHook)
	s.mux.HandleFunc("GET /_admin/stats", s.handleStats)
	s.mux.HandleFunc("POST /_admin/reset", s.handleReset)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	return s
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// Reset clears counters and optionally changes fail_first_n.
func (s *Server) Reset(failFirstN *int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if failFirstN != nil {
		s.failFirstN = *failFirstN
		if s.failFirstN < 0 {
			s.failFirstN = 0
		}
	}
	s.failedCount = 0
	s.rejectedCount = 0
	s.failedCalls = make([]FailedCall, 0)
	s.accepted = make([]AcceptedDelivery, 0)
	s.effects = make(map[string]int)
	s.uniqueEffects = 0
}

// Stats returns a snapshot of the current state.
func (s *Server) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	effects := make(map[string]int, len(s.effects))
	for k, v := range s.effects {
		effects[k] = v
	}
	remaining := s.failFirstN - s.failedCount
	if remaining < 0 {
		remaining = 0
	}
	return Stats{
		FailFirstN:      s.failFirstN,
		FailRemaining:   remaining,
		FailedCount:     s.failedCount,
		RejectedCount:   s.rejectedCount,
		DeliveriesCount: len(s.accepted),
		UniqueEffects:   s.uniqueEffects,
		Effects:         effects,
		Accepted:        append([]AcceptedDelivery(nil), s.accepted...),
		Failed:          append([]FailedCall(nil), s.failedCalls...),
	}
}

func (s *Server) handleHook(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "cannot read body"})
		return
	}
	if len(body) > maxBodyBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "body too large"})
		return
	}
	timestamp := r.Header.Get("X-Event-Timestamp")
	signature := r.Header.Get("X-Signature")
	eventID := r.Header.Get("X-Event-Id")
	eventType := r.Header.Get("X-Event-Type")
	if timestamp == "" || signature == "" {
		s.recordRejected()
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing signature"})
		return
	}
	expected := sign(s.secret, timestamp, body)
	if subtle.ConstantTimeCompare([]byte(signature), []byte(expected)) != 1 {
		s.recordRejected()
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid signature"})
		return
	}
	if eventID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing X-Event-Id"})
		return
	}

	now := time.Now().UTC()
	s.mu.Lock()
	if s.failedCount < s.failFirstN {
		s.failedCount++
		s.failedCalls = append(s.failedCalls, FailedCall{EventID: eventID, ReceivedAt: now, Attempt: s.failedCount})
		attempt := s.failedCount
		s.mu.Unlock()
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"error": "simulated failure", "attempt": attempt, "event_id": eventID,
		})
		return
	}
	s.effects[eventID]++
	duplicate := s.effects[eventID] > 1
	if !duplicate {
		s.uniqueEffects++
	}
	s.accepted = append(s.accepted, AcceptedDelivery{EventID: eventID, EventType: eventType, ReceivedAt: now})
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "event_id": eventID, "duplicate": duplicate})
}

func (s *Server) recordRejected() {
	s.mu.Lock()
	s.rejectedCount++
	s.mu.Unlock()
}

func (s *Server) handleStats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Stats())
}

func (s *Server) handleReset(w http.ResponseWriter, r *http.Request) {
	var req struct {
		FailFirstN *int `json:"fail_first_n"`
	}
	err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req)
	if err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	s.Reset(req.FailFirstN)
	writeJSON(w, http.StatusOK, s.Stats())
}

func sign(secret, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
