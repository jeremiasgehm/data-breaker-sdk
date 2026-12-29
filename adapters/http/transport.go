package httpbreaker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/jeremiasgehm/data-breaker-sdk/breaker"
)

const (
	// HeaderSource indicates where the HTTP response originated (LIVE, CACHE, FALLBACK).
	HeaderSource = "X-Data-Breaker-Source"
	// HeaderStale indicates whether the HTTP response was served from stale/fallback data.
	HeaderStale = "X-Data-Breaker-Stale"
	// HeaderState reports the circuit breaker state at execution time (CLOSED, OPEN, HALF-OPEN).
	HeaderState = "X-Data-Breaker-State"
	// HeaderCacheAge reports the age of the cached payload when served from stale cache.
	HeaderCacheAge = "X-Data-Breaker-Cache-Age"

	defaultMaxBodyBytes int64 = 10 << 20 // 10 MiB
)

// CachedResponse is a replayable, JSON-serializable HTTP response snapshot that works
// seamlessly with MemoryCache, FileCache, RedisCache, and S3/GCS ObjectCache.
type CachedResponse struct {
	StatusCode int         `json:"status_code"`
	Status     string      `json:"status"`
	Header     http.Header `json:"header"`
	Body       []byte      `json:"body"`
}

// StatusError represents an upstream HTTP response whose status code is classified as a failure.
type StatusError struct {
	StatusCode int
	Status     string
	Body       []byte
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("httpbreaker: upstream returned failure status %d (%s)", e.StatusCode, e.Status)
}

// DefaultIsFailureStatus classifies 5xx server errors and 429 Too Many Requests as circuit failures,
// while allowing 2xx, 3xx, and client errors (e.g. 400, 404) through without tripping the breaker.
func DefaultIsFailureStatus(statusCode int) bool {
	return statusCode >= http.StatusInternalServerError || statusCode == http.StatusTooManyRequests
}

// TransportOptions configures a client-side circuit-breaking http.RoundTripper.
type TransportOptions struct {
	// Base is the underlying http.RoundTripper (defaults to http.DefaultTransport).
	Base http.RoundTripper

	// IsFailureStatus determines which HTTP status codes count as circuit failures.
	// Defaults to DefaultIsFailureStatus (5xx and 429).
	IsFailureStatus func(statusCode int) bool

	// MaxBodyBytes caps how many bytes are buffered per response (defaults to 10 MiB).
	MaxBodyBytes int64

	// Fallback optionally returns a custom CachedResponse when live upstream and stale cache both fail.
	Fallback func(ctx context.Context, req *http.Request, err error) (CachedResponse, error)
}

// Transport implements http.RoundTripper backed by a DataBreaker[CachedResponse].
// It protects outbound HTTP calls in data ingestion pipelines, applies Data Quality validation
// to response payloads, and transparently serves stale cached responses with lineage headers.
type Transport struct {
	base            http.RoundTripper
	breaker         *breaker.DataBreaker[CachedResponse]
	isFailureStatus func(int) bool
	maxBodyBytes    int64
	fallback        func(ctx context.Context, req *http.Request, err error) (CachedResponse, error)
}

// NewTransport creates a circuit-breaking http.RoundTripper.
func NewTransport(db *breaker.DataBreaker[CachedResponse], opts TransportOptions) (*Transport, error) {
	if db == nil {
		return nil, errors.New("httpbreaker: DataBreaker must not be nil")
	}
	base := opts.Base
	if base == nil {
		base = http.DefaultTransport
	}
	isFail := opts.IsFailureStatus
	if isFail == nil {
		isFail = DefaultIsFailureStatus
	}
	maxBytes := opts.MaxBodyBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxBodyBytes
	}
	return &Transport{
		base:            base,
		breaker:         db,
		isFailureStatus: isFail,
		maxBodyBytes:    maxBytes,
		fallback:        opts.Fallback,
	}, nil
}

// RoundTrip executes req through the DataBreaker, returning a fresh *http.Response annotated
// with X-Data-Breaker-* lineage headers.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	action := func(ctx context.Context) (CachedResponse, error) {
		clonedReq := req.Clone(ctx)
		resp, err := t.base.RoundTrip(clonedReq)
		if err != nil {
			return CachedResponse{}, err
		}
		defer func() { _ = resp.Body.Close() }()

		body, err := readBoundedBody(resp.Body, t.maxBodyBytes)
		if err != nil {
			return CachedResponse{}, err
		}

		if t.isFailureStatus(resp.StatusCode) {
			return CachedResponse{}, &StatusError{
				StatusCode: resp.StatusCode,
				Status:     resp.Status,
				Body:       body,
			}
		}

		return CachedResponse{
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
			Header:     resp.Header.Clone(),
			Body:       body,
		}, nil
	}

	var fb func(context.Context, error) (CachedResponse, error)
	if t.fallback != nil {
		fb = func(ctx context.Context, err error) (CachedResponse, error) {
			return t.fallback(ctx, req, err)
		}
	}

	res, err := t.breaker.Execute(req.Context(), action, fb)
	if err != nil {
		return nil, err
	}

	return buildHTTPResponse(req, res), nil
}

func readBoundedBody(r io.Reader, limit int64) ([]byte, error) {
	if r == nil {
		return nil, nil
	}
	limited := io.LimitReader(r, limit+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("httpbreaker: read response body: %w", err)
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("httpbreaker: response body exceeded limit of %d bytes", limit)
	}
	return data, nil
}

func buildHTTPResponse(req *http.Request, res breaker.Result[CachedResponse]) *http.Response {
	snap := res.Value
	hdr := http.Header{}
	if snap.Header != nil {
		hdr = snap.Header.Clone()
	}
	statusCode := snap.StatusCode
	if statusCode == 0 {
		statusCode = http.StatusOK
	}
	status := snap.Status
	if status == "" {
		status = fmt.Sprintf("%d %s", statusCode, http.StatusText(statusCode))
	}

	setLineageHeaders(hdr, res)
	hdr.Set("Content-Length", strconv.Itoa(len(snap.Body)))

	return &http.Response{
		Status:        status,
		StatusCode:    statusCode,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        hdr,
		Body:          io.NopCloser(bytes.NewReader(snap.Body)),
		ContentLength: int64(len(snap.Body)),
		Request:       req,
	}
}

func setLineageHeaders(hdr http.Header, res breaker.Result[CachedResponse]) {
	hdr.Set(HeaderSource, res.Source.String())
	hdr.Set(HeaderStale, strconv.FormatBool(res.IsStale))
	hdr.Set(HeaderState, res.State.String())
	if res.IsStale && res.Age > 0 {
		hdr.Set(HeaderCacheAge, res.Age.Round(time.Millisecond).String())
	}
}
