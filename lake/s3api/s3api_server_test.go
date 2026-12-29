package s3api

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// newTestRouter returns the router with GetObject served by get.
func newTestRouter(log *slog.Logger, get handlerFunc) http.Handler {
	s3a := &S3ApiServer{log: log}
	router := s3a.newRouter()
	router.Get(string(opGetObject)).Handler(s3a.handle(opGetObject, get))
	return router
}

// newTestServer starts a server whose GetObject is served by get. The returned
// buffer holds the server's log; read it only after closing the server.
func newTestServer(t *testing.T, get handlerFunc) (*httptest.Server, *bytes.Buffer) {
	t.Helper()
	var log bytes.Buffer
	srv := httptest.NewServer(newTestRouter(slog.New(slog.NewTextHandler(&log, nil)), get))
	t.Cleanup(srv.Close)
	return srv, &log
}

func checkS3Error(t *testing.T, resp *http.Response, want *s3Error, resource string) {
	t.Helper()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var got errorResponse
	if err := xml.Unmarshal(body, &got); err != nil {
		t.Fatalf("body %q: %v", body, err)
	}
	if resp.StatusCode != want.Status || got.Code != want.Code || got.Message != want.Message || got.Resource != resource {
		t.Errorf("got status %d, %+v; want %d, %s, resource %q", resp.StatusCode, got, want.Status, want.Code, resource)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/xml" {
		t.Errorf("Content-Type = %q", ct)
	}
	id := resp.Header.Get("x-amz-request-id")
	if !regexp.MustCompile(`^[0-9A-F]{16}$`).MatchString(id) || got.RequestID != id {
		t.Errorf("request ID: header %q, body %q", id, got.RequestID)
	}
}

func get(t *testing.T, method, url string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestErrorResponses(t *testing.T) {
	srv, _ := newTestServer(t, func(http.ResponseWriter, *s3Request) error { return ErrNoSuchKey })
	checkS3Error(t, get(t, "GET", srv.URL+"/bkt/a//b"), ErrNoSuchKey, "/bkt/a//b")
	checkS3Error(t, get(t, "GET", srv.URL+"/bkt/k?acl"), errNotImplemented, "/bkt/k")
	checkS3Error(t, get(t, "GET", srv.URL+"/Bad_Bucket/k"), errInvalidBucketName, "/Bad_Bucket/k")
	checkS3Error(t, get(t, "GET", srv.URL+"/bkt/%3Cx%3E&y"), ErrNoSuchKey, "/bkt/<x>&y")

	resp := get(t, "HEAD", srv.URL+"/bkt/k?acl")
	if resp.StatusCode != http.StatusNotImplemented || resp.Header.Get("x-amz-request-id") == "" {
		t.Errorf("HEAD: status %d, headers %v", resp.StatusCode, resp.Header)
	}
}

func TestHandlerGetsRequest(t *testing.T) {
	srv, log := newTestServer(t, func(w http.ResponseWriter, r *s3Request) error {
		_, err := io.WriteString(w, r.Bucket+"|"+r.Key)
		return err
	})
	resp := get(t, "GET", srv.URL+"/bkt/a//b?X-Amz-Signature=secret")
	if body, _ := io.ReadAll(resp.Body); resp.StatusCode != 200 || string(body) != "bkt|a//b" {
		t.Errorf("status %d, body %q", resp.StatusCode, body)
	}
	srv.Close()
	for _, want := range []string{"op=GetObject", "status=200", "bytes=8", "path=/bkt/a//b", resp.Header.Get("x-amz-request-id")} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("log lacks %q: %s", want, log)
		}
	}
	if strings.Contains(log.String(), "secret") {
		t.Errorf("log contains the signature: %s", log)
	}
}

func TestHandlerFailsBeforeWriting(t *testing.T) {
	for name, fail := range map[string]func() error{
		"error": func() error { return errors.New("disk on fire") },
		"panic": func() error { panic("disk on fire") },
	} {
		t.Run(name, func(t *testing.T) {
			srv, log := newTestServer(t, func(w http.ResponseWriter, r *s3Request) error {
				w.Header().Set("Content-Length", "1000000")
				w.Header().Set("ETag", `"abc"`)
				return fail()
			})
			resp := get(t, "GET", srv.URL+"/bkt/k")
			if etag := resp.Header.Get("ETag"); etag != "" {
				t.Errorf("error response has ETag %s", etag)
			}
			checkS3Error(t, resp, errInternalError, "/bkt/k")
			srv.Close()
			if !strings.Contains(log.String(), "disk on fire") {
				t.Errorf("log lacks the cause: %s", log)
			}
		})
	}
}

// A failure halfway through an object must reach the client as a broken
// download, never as a complete response or as XML inside the data.
func TestHandlerFailsAfterWriting(t *testing.T) {
	for name, fail := range map[string]func() error{
		"error":   func() error { return errors.New("disk on fire") },
		"s3Error": func() error { return errInternalError },
		"panic":   func() error { panic("disk on fire") },
	} {
		for _, contentLength := range []string{"", "1000"} {
			t.Run(name+"/length="+contentLength, func(t *testing.T) {
				srv, log := newTestServer(t, func(w http.ResponseWriter, r *s3Request) error {
					if contentLength != "" {
						w.Header().Set("Content-Length", contentLength)
					}
					io.WriteString(w, "partial")
					http.NewResponseController(w).Flush()
					return fail()
				})
				resp := get(t, "GET", srv.URL+"/bkt/k")
				body, err := io.ReadAll(resp.Body)
				if err == nil {
					t.Error("client saw a complete response")
				}
				if string(body) != "partial" {
					t.Errorf("body = %q", body)
				}
				srv.Close()
				if !strings.Contains(log.String(), "aborted=true") {
					t.Errorf("log: %s", log)
				}
			})
		}
	}
}

func TestServeFinishesRequestsOnShutdown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		io.WriteString(w, "done")
	})
	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() { served <- serve(ctx, slog.New(slog.DiscardHandler), ln, handler) }()

	body := make(chan string, 1)
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String())
		if err != nil {
			body <- err.Error()
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		body <- string(b)
	}()

	<-started
	cancel()
	// Wait until the listener is closed, so shutdown is under way.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			break
		}
		c.Close()
		if time.Now().After(deadline) {
			t.Fatal("still accepting connections after shutdown began")
		}
	}
	select {
	case err := <-served:
		t.Fatalf("serve returned with a request in flight: %v", err)
	default:
	}
	close(release)
	if got := <-body; got != "done" {
		t.Errorf("request in flight got %q", got)
	}
	if err := <-served; err != nil {
		t.Errorf("serve: %v", err)
	}
}

// Every route must require authentication, those of other operations included.
func TestAllRoutesAuthenticate(t *testing.T) {
	var log bytes.Buffer
	router := (&S3ApiServer{log: slog.New(slog.NewTextHandler(&log, nil)), iam: testIAM(t)}).newRouter()
	for _, method := range []string{"GET", "HEAD", "PUT", "POST", "DELETE", "OPTIONS", "PATCH"} {
		for _, uri := range []string{"/", "/bkt", "/bkt/", "/bkt/k", "/bkt/k?acl", "/bkt/k?versionId=v", "/bkt/k?uploads", "/bkt?delete", "/bkt/?delete", "/bkt?list-type=2", "/bkt/?list-type=2", "/bkt?versions", "/bkt?uploads", "/bkt?location", "/bkt/k?uploadId=u", "/bkt/k?partNumber=1&uploadId=u", "//k"} {
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest(method, uri, nil))
			denied := method == "HEAD" || strings.Contains(w.Body.String(), "<Code>AccessDenied</Code>")
			if w.Code != http.StatusForbidden || !denied {
				t.Errorf("%s %s without credentials: status %d, %s", method, uri, w.Code, w.Body)
			}
		}
	}
	arn := url.PathEscape(testTableBucketARN("lake"))
	for _, method := range []string{"GET", "HEAD", "PUT", "POST", "DELETE", "OPTIONS", "PATCH"} {
		for _, uri := range []string{"/", "/buckets", "/buckets/" + arn, "/buckets/x", "/namespaces/" + arn, "/namespaces/" + arn + "/n", "/tables/" + arn, "/tables/" + arn + "/n/t", "/tables/" + arn + "/n/t/rename", "/tables/" + arn + "/n/t/metadata-location", "/get-table", "/bkt/k", "/iceberg", "/iceberg/v1/config", "/iceberg/v1/" + arn + "/namespaces", "/iceberg/v1/" + arn + "/namespaces/n", "/iceberg/v1/" + arn + "/namespaces/n/tables", "/iceberg/v1/" + arn + "/namespaces/n/tables/t", "/iceberg/v1/" + arn + "/tables/rename"} {
			r := httptest.NewRequest(method, uri, nil)
			r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+testAccessKey+"/"+time.Now().UTC().Format("20060102")+"/us-east-1/s3tables/aws4_request, SignedHeaders=host;x-amz-date, Signature=0")
			r.Header.Set("X-Amz-Date", time.Now().UTC().Format(iso8601Format))
			w := httptest.NewRecorder()
			router.ServeHTTP(w, r)
			kind := w.Header().Get("X-Amzn-Errortype")
			if strings.HasPrefix(uri, "/iceberg") && strings.Contains(w.Body.String(), `"type":"ForbiddenException"`) {
				kind = "ForbiddenException"
			}
			if w.Code != http.StatusForbidden || kind != "ForbiddenException" {
				t.Errorf("%s %s of S3 Tables with a wrong signature: status %d, %s", method, uri, w.Code, w.Body)
			}
		}
	}
	if !strings.Contains(log.String(), `identity=""`) {
		t.Errorf("log: %s", log.String())
	}
}

func TestRunNeedsAuthenticationOutsideLoopback(t *testing.T) {
	config := filepath.Join(t.TempDir(), "identities.json")
	if err := os.WriteFile(config, []byte(`{"identities": [{"name": "alice", "credentials": [{"accessKey": "A", "secretKey": "hush"}]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	metadata := metadataConfig(t, `{"store": "memory"}`)
	stopped, cancel := context.WithCancel(t.Context())
	cancel() // Run stops as soon as it is serving
	for _, tt := range []struct {
		opts Options
		want string // empty if Run must succeed
	}{
		{Options{Addr: "127.0.0.1:0"}, ""},
		{Options{Addr: "0.0.0.0:0"}, "without authentication"},
		{Options{Addr: ":0"}, "without authentication"},
		{Options{Addr: "0.0.0.0:0", ConfigPath: config}, ""},
		{Options{Addr: "127.0.0.1:0", ConfigPath: config + ".missing"}, "load identities"},
		{Options{Addr: "127.0.0.1:0", AccountID: testAccountID}, ""},
		{Options{Addr: "127.0.0.1:0", AccountID: testAccountID + "3"}, "12 digits"},
	} {
		tt.opts.MetadataPath = metadata
		err := Run(stopped, slog.New(slog.DiscardHandler), tt.opts)
		if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
			t.Errorf("Run(%+v) = %v, want %q", tt.opts, err, tt.want)
		}
	}
}

func newTestLog(t *testing.T) *slog.Logger {
	return slog.New(slog.NewTextHandler(t.Output(), nil))
}
