package httpbreaker

import (
	"bytes"
	"context"
	"errors"
	"net/http"

	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

// MiddlewareOptions configures the server-side HTTP circuit breaker middleware.
type MiddlewareOptions struct {
	// IsFailureStatus classifies handler response codes as failures (defaults to DefaultIsFailureStatus).
	IsFailureStatus func(statusCode int) bool

	// Fallback optionally synthesizes a CachedResponse if live handling and stale cache fail.
	Fallback func(ctx context.Context, r *http.Request, err error) (CachedResponse, error)

	// OnError writes the HTTP error response when execution fails with no available fallback.
	// Defaults to 503 Service Unavailable with X-Data-Breaker-* headers.
	OnError func(w http.ResponseWriter, r *http.Request, state breaker.State, err error)
}

type responseRecorder struct {
	header     http.Header
	statusCode int
	body       bytes.Buffer
}

func newResponseRecorder() *responseRecorder {
	return &responseRecorder{
		header:     make(http.Header),
		statusCode: http.StatusOK,
	}
}

func (rec *responseRecorder) Header() http.Header {
	return rec.header
}

func (rec *responseRecorder) WriteHeader(code int) {
	rec.statusCode = code
}

func (rec *responseRecorder) Write(p []byte) (int, error) {
	return rec.body.Write(p)
}

// Middleware wraps an http.Handler with a DataBreaker[CachedResponse], protecting data APIs
// against downstream instability while automatically serving stale cached payloads and lineage headers.
func Middleware(db *breaker.DataBreaker[CachedResponse], opts MiddlewareOptions) (func(http.Handler) http.Handler, error) {
	if db == nil {
		return nil, errors.New("httpbreaker: DataBreaker must not be nil")
	}
	isFail := opts.IsFailureStatus
	if isFail == nil {
		isFail = DefaultIsFailureStatus
	}
	onErr := opts.OnError
	if onErr == nil {
		onErr = defaultMiddlewareErrorHandler
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			action := func(ctx context.Context) (CachedResponse, error) {
				rec := newResponseRecorder()
				next.ServeHTTP(rec, r.WithContext(ctx))

				if isFail(rec.statusCode) {
					return CachedResponse{}, &StatusError{
						StatusCode: rec.statusCode,
						Status:     http.StatusText(rec.statusCode),
						Body:       rec.body.Bytes(),
					}
				}
				return CachedResponse{
					StatusCode: rec.statusCode,
					Status:     http.StatusText(rec.statusCode),
					Header:     rec.header.Clone(),
					Body:       rec.body.Bytes(),
				}, nil
			}

			var fb func(context.Context, error) (CachedResponse, error)
			if opts.Fallback != nil {
				fb = func(ctx context.Context, err error) (CachedResponse, error) {
					return opts.Fallback(ctx, r, err)
				}
			}

			res, err := db.Execute(r.Context(), action, fb)
			if err != nil {
				onErr(w, r, res.State, err)
				return
			}

			dst := w.Header()
			for k, vals := range res.Value.Header {
				for _, v := range vals {
					dst.Add(k, v)
				}
			}
			setLineageHeaders(dst, res)

			statusCode := res.Value.StatusCode
			if statusCode == 0 {
				statusCode = http.StatusOK
			}
			w.WriteHeader(statusCode)
			_, _ = w.Write(res.Value.Body)
		})
	}, nil
}

func defaultMiddlewareErrorHandler(w http.ResponseWriter, _ *http.Request, state breaker.State, err error) {
	w.Header().Set(HeaderSource, breaker.SourceNone.String())
	w.Header().Set(HeaderStale, "false")
	w.Header().Set(HeaderState, state.String())
	http.Error(w, http.StatusText(http.StatusServiceUnavailable)+": "+err.Error(), http.StatusServiceUnavailable)
}

// MetricsHandler exposes MetricsObserver counters in Prometheus text exposition format
// with zero external dependencies.
func MetricsHandler(observers ...*breaker.MetricsObserver) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		for _, obs := range observers {
			if obs == nil {
				continue
			}
			_, _ = w.Write([]byte(obs.PrometheusText()))
		}
	})
}
