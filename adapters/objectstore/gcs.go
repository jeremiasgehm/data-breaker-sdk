package objectstore

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// GCSConfig configures the zero-dependency Google Cloud Storage JSON API client.
type GCSConfig struct {
	// Endpoint overrides the default GCS endpoint (defaults to "https://storage.googleapis.com").
	// Useful for fake-gcs-server or local emulator testing.
	Endpoint string

	// HTTPClient overrides http.DefaultClient (e.g. pass an oauth2/google.DefaultClient for ADC/Workload Identity).
	HTTPClient *http.Client

	// TokenSource optionally supplies a Bearer access token per request when not using an OAuth2 HTTPClient.
	TokenSource func(ctx context.Context) (string, error)
}

// GCSClient implements ObjectClient against the official Google Cloud Storage JSON API.
type GCSClient struct {
	endpoint    string
	httpClient  *http.Client
	tokenSource func(ctx context.Context) (string, error)
}

// NewGCSClient creates a Google Cloud Storage ObjectClient.
func NewGCSClient(cfg GCSConfig) *GCSClient {
	endpoint := strings.TrimRight(cfg.Endpoint, "/")
	if endpoint == "" {
		endpoint = "https://storage.googleapis.com"
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	return &GCSClient{
		endpoint:    endpoint,
		httpClient:  client,
		tokenSource: cfg.TokenSource,
	}
}

// PutObject uploads data using the GCS JSON simple media upload endpoint.
func (c *GCSClient) PutObject(ctx context.Context, bucket, key string, data []byte, contentType string) error {
	targetURL := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=media&name=%s",
		c.endpoint, url.PathEscape(bucket), url.QueryEscape(strings.TrimLeft(key, "/")))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("objectstore: create gcs upload request: %w", err)
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	req.Header.Set("Content-Type", contentType)
	req.ContentLength = int64(len(data))

	if err := c.applyAuth(ctx, req); err != nil {
		return err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("objectstore: gcs put object: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("objectstore: gcs put failed with status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// GetObject downloads an object using the GCS JSON media download endpoint.
func (c *GCSClient) GetObject(ctx context.Context, bucket, key string) ([]byte, error) {
	targetURL := fmt.Sprintf("%s/storage/v1/b/%s/o/%s?alt=media",
		c.endpoint, url.PathEscape(bucket), url.PathEscape(strings.TrimLeft(key, "/")))

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, fmt.Errorf("objectstore: create gcs get request: %w", err)
	}
	if err := c.applyAuth(ctx, req); err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("objectstore: gcs get object: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrObjectNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("objectstore: gcs get failed with status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("objectstore: read gcs body: %w", err)
	}
	return data, nil
}

func (c *GCSClient) applyAuth(ctx context.Context, req *http.Request) error {
	if c.tokenSource == nil {
		return nil
	}
	token, err := c.tokenSource(ctx)
	if err != nil {
		return fmt.Errorf("objectstore: gcs token source: %w", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return nil
}

// Compile-time check that GCSClient implements ObjectClient.
var _ ObjectClient = (*GCSClient)(nil)
