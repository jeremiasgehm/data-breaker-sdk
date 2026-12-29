package objectstore

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

// S3Config configures the zero-dependency S3-compatible client (AWS S3, MinIO, Cloudflare R2, LocalStack).
type S3Config struct {
	// Endpoint overrides the default AWS S3 endpoint (e.g. "http://localhost:9000" for MinIO).
	Endpoint string

	// Region is the AWS region used for SigV4 signing (defaults to "us-east-1").
	Region string

	// AccessKeyID and SecretAccessKey are credentials for AWS SigV4 request signing.
	AccessKeyID     string
	SecretAccessKey string

	// SessionToken is optional temporary STS session token.
	SessionToken string

	// UsePathStyle forces path-style URLs (/{bucket}/{key}). Automatically enabled when Endpoint is set.
	UsePathStyle bool

	// HTTPClient overrides http.DefaultClient.
	HTTPClient *http.Client

	// Clock overrides time.Now for deterministic SigV4 testing.
	Clock func() time.Time
}

// S3Client implements ObjectClient using pure Go stdlib HTTP and AWS Signature Version 4.
type S3Client struct {
	endpoint        string
	region          string
	accessKeyID     string
	secretAccessKey string
	sessionToken    string
	usePathStyle    bool
	httpClient      *http.Client
	clock           func() time.Time
}

// NewS3Client constructs an S3-compatible ObjectClient.
func NewS3Client(cfg S3Config) (*S3Client, error) {
	region := cfg.Region
	if region == "" {
		region = "us-east-1"
	}
	usePathStyle := cfg.UsePathStyle
	endpoint := strings.TrimRight(cfg.Endpoint, "/")
	if endpoint != "" {
		usePathStyle = true
	} else {
		endpoint = fmt.Sprintf("https://s3.%s.amazonaws.com", region)
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &S3Client{
		endpoint:        endpoint,
		region:          region,
		accessKeyID:     cfg.AccessKeyID,
		secretAccessKey: cfg.SecretAccessKey,
		sessionToken:    cfg.SessionToken,
		usePathStyle:    usePathStyle,
		httpClient:      client,
		clock:           clock,
	}, nil
}

func (c *S3Client) objectURL(bucket, key string) (string, error) {
	u, err := url.Parse(c.endpoint)
	if err != nil {
		return "", fmt.Errorf("objectstore: parse s3 endpoint: %w", err)
	}
	encodedKey := encodeS3Path(key)
	if c.usePathStyle {
		u.Path = "/" + url.PathEscape(bucket) + "/" + encodedKey
	} else {
		u.Host = bucket + "." + u.Host
		u.Path = "/" + encodedKey
	}
	return u.String(), nil
}

func encodeS3Path(key string) string {
	parts := strings.Split(strings.TrimLeft(key, "/"), "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
}

// PutObject uploads data to S3/MinIO using AWS SigV4 authentication.
func (c *S3Client) PutObject(ctx context.Context, bucket, key string, data []byte, contentType string) error {
	targetURL, err := c.objectURL(bucket, key)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, targetURL, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("objectstore: create s3 put request: %w", err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	req.ContentLength = int64(len(data))

	c.signV4(req, data)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("objectstore: s3 put object: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("objectstore: s3 put failed with status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// GetObject downloads an object from S3/MinIO using AWS SigV4 authentication.
func (c *S3Client) GetObject(ctx context.Context, bucket, key string) ([]byte, error) {
	targetURL, err := c.objectURL(bucket, key)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, fmt.Errorf("objectstore: create s3 get request: %w", err)
	}

	c.signV4(req, nil)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("objectstore: s3 get object: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrObjectNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("objectstore: s3 get failed with status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("objectstore: read s3 body: %w", err)
	}
	return data, nil
}

// signV4 signs req with AWS Signature Version 4 when credentials are configured.
func (c *S3Client) signV4(req *http.Request, payload []byte) {
	now := c.clock().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	payloadHash := sha256Hex(payload)

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if c.sessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", c.sessionToken)
	}

	if c.accessKeyID == "" || c.secretAccessKey == "" {
		return
	}

	canonicalHeadersMap := map[string]string{
		"host":                 req.URL.Host,
		"x-amz-content-sha256": payloadHash,
		"x-amz-date":           amzDate,
	}
	if c.sessionToken != "" {
		canonicalHeadersMap["x-amz-security-token"] = c.sessionToken
	}
	if ct := req.Header.Get("Content-Type"); ct != "" {
		canonicalHeadersMap["content-type"] = strings.TrimSpace(ct)
	}

	headerKeys := make([]string, 0, len(canonicalHeadersMap))
	for k := range canonicalHeadersMap {
		headerKeys = append(headerKeys, k)
	}
	sort.Strings(headerKeys)

	var canonicalHeaders strings.Builder
	for _, k := range headerKeys {
		canonicalHeaders.WriteString(k)
		canonicalHeaders.WriteByte(':')
		canonicalHeaders.WriteString(canonicalHeadersMap[k])
		canonicalHeaders.WriteByte('\n')
	}
	signedHeaders := strings.Join(headerKeys, ";")

	canonicalURI := req.URL.EscapedPath()
	if canonicalURI == "" {
		canonicalURI = "/"
	}
	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		req.URL.RawQuery,
		canonicalHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")

	credentialScope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, c.region)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+c.secretAccessKey), dateStamp)
	kRegion := hmacSHA256(kDate, c.region)
	kService := hmacSHA256(kRegion, "s3")
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	authHeader := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		c.accessKeyID, credentialScope, signedHeaders, signature)
	req.Header.Set("Authorization", authHeader)
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(data))
	return mac.Sum(nil)
}

// Compile-time check that S3Client implements ObjectClient.
var _ ObjectClient = (*S3Client)(nil)

// ErrMissingCredentials can be used by callers validating S3Config in strict environments.
var ErrMissingCredentials = errors.New("objectstore: missing credentials")
