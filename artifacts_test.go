package orbitspace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/orbitmesh-official/orbitspace-go-sdk/api"
)

func receipt(raw, body string) api.ArtifactDownload {
	sum := sha256.Sum256([]byte(body))
	return api.ArtifactDownload{URL: Ptr(raw), SizeBytes: Ptr(fmt.Sprint(len(body))), ChecksumSha256: Ptr(hex.EncodeToString(sum[:])), ExpiresAt: Ptr(time.Now().Add(time.Minute))}
}
func TestVerifiedAtomicDownloadAndCapabilityIsolation(t *testing.T) {
	body := "document result"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-OrbitSpace-Tenant") != "" || r.Header.Get("Cookie") != "" {
			t.Error("credentials leaked to capability")
		}
		fmt.Fprint(w, body)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	dir := t.TempDir()
	target := filepath.Join(dir, "result.txt")
	r := receipt(server.URL+"/objects/id?signature=capability", body)
	opts := DownloadOptions{MaxBytes: 100, Destinations: []Destination{{server.URL, "/objects/"}}}
	v, e := DownloadFile(ctx, r, target, opts)
	if e != nil || v.SizeBytes != int64(len(body)) {
		t.Fatalf("download %v", e)
	}
	r.ChecksumSha256 = Ptr(strings.Repeat("0", 64))
	if _, e = DownloadFile(ctx, r, target, opts); e == nil {
		t.Fatal("bad hash accepted")
	}
	b, _ := os.ReadFile(target)
	if string(b) != body {
		t.Fatal("unverified file replaced result")
	}
	files, _ := os.ReadDir(dir)
	if len(files) != 1 {
		t.Fatal("staging file leaked")
	}
	for _, test := range []struct {
		name   string
		change func(*api.ArtifactDownload, *DownloadOptions)
	}{{"oversize", func(r *api.ArtifactDownload, o *DownloadOptions) { o.MaxBytes = 1 }}, {"expired", func(r *api.ArtifactDownload, o *DownloadOptions) { r.ExpiresAt = Ptr(time.Now().Add(-time.Second)) }}, {"path prefix", func(r *api.ArtifactDownload, o *DownloadOptions) { r.URL = Ptr(server.URL + "/objects-evil/id") }}, {"truncated", func(r *api.ArtifactDownload, o *DownloadOptions) { r.SizeBytes = Ptr("99") }}} {
		t.Run(test.name, func(t *testing.T) {
			r := receipt(server.URL+"/objects/id", body)
			o := opts
			test.change(&r, &o)
			if _, e := DownloadFile(ctx, r, target, o); e == nil {
				t.Fatal("unsafe download accepted")
			}
		})
	}
}
func TestArtifactRedirectNotFollowed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://outside.invalid/secret")
		w.WriteHeader(302)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, e := DownloadFile(ctx, receipt(server.URL+"/objects/id", ""), filepath.Join(t.TempDir(), "x"), DownloadOptions{MaxBytes: 100, Destinations: []Destination{{server.URL, "/objects"}}})
	if e == nil {
		t.Fatal("redirect accepted")
	}
}

type failedDownloadTransport struct{}

func (failedDownloadTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, context.DeadlineExceeded
}
func TestDownloadErrorsDoNotLogCapabilitySecrets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := DownloadFile(ctx, receipt("https://files.example.com/objects/result?signature=private-capability", ""), filepath.Join(t.TempDir(), "result"), DownloadOptions{MaxBytes: 100, Destinations: []Destination{{"https://files.example.com", "/objects"}}, HTTPClient: &http.Client{Transport: failedDownloadTransport{}}})
	if err == nil || strings.Contains(err.Error(), "private-capability") || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("capability diagnostic was not redacted: %v", err)
	}
}
