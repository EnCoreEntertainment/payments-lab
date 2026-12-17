package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

type ctxKey int

const (
	requestIDKey ctxKey = iota
	loggerKey
)

func requestIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(requestIDKey).(string); ok {
		return v
	}
	return ""
}

func loggerFromContext(ctx context.Context, fallback *slog.Logger) *slog.Logger {
	if v, ok := ctx.Value(loggerKey).(*slog.Logger); ok && v != nil {
		return v
	}
	if fallback != nil {
		return fallback
	}
	return slog.Default()
}

func validRequestID(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for _, r := range s {
		if r < 0x20 || r > 0x7e {
			return false
		}
	}
	return true
}

func (a *API) requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rid := r.Header.Get("X-Request-Id")
		if !validRequestID(rid) {
			rid = uuid.NewString()
		}
		ctx := context.WithValue(r.Context(), requestIDKey, rid)
		logger := a.log.With("request_id", rid)
		ctx = context.WithValue(ctx, loggerKey, logger)
		w.Header().Set("X-Request-Id", rid)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int
	wrote  bool
}

func (w *statusWriter) WriteHeader(code int) {
	if w.wrote {
		return
	}
	w.status = code
	w.wrote = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += n
	return n, err
}

func (a *API) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		loggerFromContext(r.Context(), a.log).Info("http request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", sw.status,
			"duration_ms", time.Since(start).Milliseconds(),
			"bytes", sw.bytes,
		)
	})
}

func (a *API) recoveryMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if p := recover(); p != nil {
				loggerFromContext(r.Context(), a.log).Error("panic recovered",
					"panic", p, "stack", string(debug.Stack()))
				writeError(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// muxErrorWriter converts the default text/plain 404 and 405 responses of
// http.ServeMux into the unified JSON error format.
type muxErrorWriter struct {
	http.ResponseWriter
	r           *http.Request
	wrote       bool
	intercepted bool
}

func (w *muxErrorWriter) WriteHeader(code int) {
	if w.wrote {
		return
	}
	w.wrote = true
	if code == http.StatusNotFound || code == http.StatusMethodNotAllowed {
		if strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
			w.intercepted = true
			w.Header().Del("Content-Type")
			w.Header().Del("X-Content-Type-Options")
			codeName := "not_found"
			message := "route not found"
			if code == http.StatusMethodNotAllowed {
				codeName = "method_not_allowed"
				message = "method not allowed"
			}
			payload, _ := json.Marshal(errorEnvelope{Error: errorBody{
				Code:      codeName,
				Message:   message,
				RequestID: requestIDFromContext(w.r.Context()),
			}})
			w.Header().Set("Content-Type", "application/json")
			w.ResponseWriter.WriteHeader(code)
			_, _ = w.ResponseWriter.Write(payload)
			return
		}
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *muxErrorWriter) Write(p []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	if w.intercepted {
		return len(p), nil
	}
	return w.ResponseWriter.Write(p)
}

func (a *API) normalizeMuxErrors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(&muxErrorWriter{ResponseWriter: w, r: r}, r)
	})
}

func (a *API) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-Api-Key")
		if key == "" || !a.cfg.ValidAPIKey(key) {
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "missing or invalid X-Api-Key")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func hashAPIKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:8])
}

// rateLimit implements a Redis fixed-window limiter per API key (per second).
// Redis failures fail open so that payments are not blocked by the limiter.
func (a *API) rateLimit(next http.Handler) http.Handler {
	if a.redis == nil || !a.cfg.RateLimitEnabled() {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-Api-Key")
		bucket := "ratelimit:" + hashAPIKey(key) + ":" + strconv.FormatInt(time.Now().Unix(), 10)
		ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
		defer cancel()
		pipe := a.redis.Pipeline()
		incr := pipe.Incr(ctx, bucket)
		pipe.Expire(ctx, bucket, 2*time.Second)
		if _, err := pipe.Exec(ctx); err != nil {
			loggerFromContext(r.Context(), a.log).Warn("redis rate limiter unavailable, allowing request", "error", err)
			next.ServeHTTP(w, r)
			return
		}
		if int(incr.Val()) > a.cfg.RateLimitRPS {
			w.Header().Set("Retry-After", "1")
			writeError(w, r, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *API) observe(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		a.metrics.HTTPDuration.WithLabelValues(r.Method, route, strconv.Itoa(sw.status)).Observe(time.Since(start).Seconds())
	})
}
