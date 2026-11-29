package orbitspace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/orbitmesh-official/orbitspace-go-sdk/api"
)

// Destination permits one exact origin and a slash-bounded path prefix.
type Destination struct{ Origin, PathPrefix string }
type DownloadOptions struct {
	MaxBytes     int64         // Mandatory upper bound, independent of declared size.
	Destinations []Destination // Mandatory reviewed capability destinations.
	HTTPClient   *http.Client  // No API credentials or tenant headers are supplied.
}

// DownloadTransportError redacts capability URLs from ordinary error logs.
// Unwrap preserves explicit transport diagnostics and errors.Is behavior.
type DownloadTransportError struct{ cause error }

func (e *DownloadTransportError) Error() string { return "orbitspace: artifact transport failed" }
func (e *DownloadTransportError) Unwrap() error { return e.cause }

type DownloadResult struct {
	SizeBytes           int64
	SHA256, ContentType string
}

func download(ctx context.Context, receipt api.ArtifactDownload, opts DownloadOptions, w io.Writer) (DownloadResult, error) {
	var result DownloadResult
	if ctx.Done() == nil || opts.MaxBytes <= 0 || receipt.URL == nil || receipt.SizeBytes == nil || receipt.ChecksumSha256 == nil || len(opts.Destinations) == 0 {
		return result, errors.New("orbitspace: download requires a context, receipt, destinations and byte limit")
	}
	rawSize := *receipt.SizeBytes
	size, err := strconv.ParseInt(rawSize, 10, 64)
	if err != nil || size < 0 || strconv.FormatInt(size, 10) != rawSize || size > opts.MaxBytes {
		return result, errors.New("orbitspace: invalid or oversized artifact receipt")
	}
	checksum := *receipt.ChecksumSha256
	decoded, err := hex.DecodeString(checksum)
	if err != nil || len(decoded) != sha256.Size || checksum != strings.ToLower(checksum) {
		return result, errors.New("orbitspace: invalid artifact checksum")
	}
	if receipt.ExpiresAt != nil && !time.Now().Before(*receipt.ExpiresAt) {
		return result, errors.New("orbitspace: artifact receipt expired")
	}
	u, err := secureEndpoint(*receipt.URL)
	if err != nil {
		return result, err
	}
	if unsafePath(u.EscapedPath()) {
		return result, errors.New("orbitspace: invalid capability path")
	}
	allowed := false
	for _, d := range opts.Destinations {
		origin, e := secureEndpoint(d.Origin)
		if e != nil || origin.Path != "" && origin.Path != "/" || origin.RawQuery != "" || d.PathPrefix == "" || !strings.HasPrefix(d.PathPrefix, "/") || strings.ContainsAny(d.PathPrefix, "?#") || unsafePath(d.PathPrefix) {
			return result, errors.New("orbitspace: invalid artifact destination")
		}
		prefix := strings.TrimRight(d.PathPrefix, "/")
		if u.Scheme == origin.Scheme && strings.EqualFold(u.Host, origin.Host) && (u.Path == prefix || strings.HasPrefix(u.Path, prefix+"/")) {
			allowed = true
		}
	}
	if !allowed {
		return result, errors.New("orbitspace: artifact destination not allowed")
	}
	hc := &http.Client{}
	if opts.HTTPClient != nil {
		*hc = *opts.HTTPClient
	}
	hc.Jar = nil
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	req, err := http.NewRequestWithContext(ctx, "GET", u.String(), nil)
	if err != nil {
		return result, err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return result, &DownloadTransportError{cause: err}
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return result, &APIError{Status: resp.StatusCode, Code: "artifact_download_failed"}
	}
	if resp.ContentLength > size {
		return result, errors.New("orbitspace: artifact content length exceeds receipt")
	}
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(w, hash), io.LimitReader(resp.Body, size+1))
	if err != nil {
		return result, err
	}
	if n != size {
		return result, errors.New("orbitspace: artifact size mismatch")
	}
	sum := hex.EncodeToString(hash.Sum(nil))
	if sum != checksum {
		return result, errors.New("orbitspace: artifact checksum mismatch")
	}
	return DownloadResult{SizeBytes: n, SHA256: sum, ContentType: resp.Header.Get("Content-Type")}, nil
}

// DownloadFile verifies a private staging file before atomically replacing destination.
// Failure or cancellation removes staging and leaves an existing destination untouched.
func DownloadFile(ctx context.Context, receipt api.ArtifactDownload, destination string, opts DownloadOptions) (DownloadResult, error) {
	f, err := os.CreateTemp(filepath.Dir(destination), ".orbitspace-download-*")
	if err != nil {
		return DownloadResult{}, err
	}
	name := f.Name()
	defer os.Remove(name)
	defer f.Close()
	result, err := download(ctx, receipt, opts, f)
	if err != nil {
		return DownloadResult{}, err
	}
	if err = ctx.Err(); err != nil {
		return DownloadResult{}, err
	}
	if err = f.Sync(); err != nil {
		return DownloadResult{}, err
	}
	if err = f.Close(); err != nil {
		return DownloadResult{}, err
	}
	if err = os.Rename(name, destination); err != nil {
		return DownloadResult{}, err
	}
	return result, nil
}

type ArtifactsService struct{ c *Client }

func (s *ArtifactsService) Get(ctx context.Context, id string) (*api.Artifact, error) {
	p, e := resourcePath("/api/v1/artifacts/", id, "")
	if e != nil {
		return nil, e
	}
	var v api.Artifact
	e = s.c.DoJSON(ctx, "GET", p, nil, &v)
	return &v, e
}
func (s *ArtifactsService) GetDownload(ctx context.Context, id string) (*api.ArtifactDownload, error) {
	p, e := resourcePath("/api/v1/artifacts/", id, "/download")
	if e != nil {
		return nil, e
	}
	var v api.ArtifactDownload
	e = s.c.DoJSON(ctx, "GET", p, nil, &v)
	return &v, e
}

// DownloadFile obtains a fresh receipt. The API origin's artifact-downloads path
// is the default destination; external S3/CDN locations require explicit review.
func (s *ArtifactsService) DownloadFile(ctx context.Context, id, path string, opts DownloadOptions) (DownloadResult, error) {
	r, e := s.GetDownload(ctx, id)
	if e != nil {
		return DownloadResult{}, e
	}
	if len(opts.Destinations) == 0 {
		opts.Destinations = []Destination{{Origin: s.c.base.Scheme + "://" + s.c.base.Host, PathPrefix: strings.TrimRight(s.c.base.Path, "/") + "/api/v1/artifact-downloads/"}}
	}
	return DownloadFile(ctx, *r, path, opts)
}
