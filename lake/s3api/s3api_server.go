// Package s3api is the S3 gateway: it speaks the S3 REST API to clients and
// acts as the control plane in front of the storage servers.
package s3api

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/gorilla/mux"
)

const (
	readHeaderTimeout = 10 * time.Second
	idleTimeout       = 120 * time.Second
	shutdownTimeout   = 30 * time.Second
)

type Options struct {
	Addr         string // address to listen on
	ConfigPath   string // identity file; empty turns authentication off
	Region       string // region that clients must sign requests for
	AccountID    string // 12 digits that own the table buckets; defaults to zeros
	MetadataPath string // metadata configuration, see OpenMetadataStore
	Master       string // host:port of the SeaweedFS master
}

// Run serves the S3 API until ctx is cancelled, then lets requests in flight
// finish.
func Run(ctx context.Context, log *slog.Logger, opts Options) error {
	accountID := cmp.Or(opts.AccountID, defaultAccountID)
	if !accountIDFormat.MatchString(accountID) {
		return fmt.Errorf("the account ID %q does not have 12 digits", accountID)
	}
	var iam *IdentityAccessManagement
	if opts.ConfigPath != "" {
		var err error
		if iam, err = loadIdentities(opts.ConfigPath, opts.Region); err != nil {
			return fmt.Errorf("load identities: %w", err)
		}
		if info, err := os.Stat(opts.ConfigPath); err == nil && info.Mode().Perm()&0o044 != 0 {
			log.Warn("other users can read the secret keys in the identity file", "path", opts.ConfigPath, "mode", info.Mode().Perm())
		}
	}

	ln, err := net.Listen("tcp", opts.Addr)
	if err != nil {
		return err
	}
	if iam == nil {
		if tcp, ok := ln.Addr().(*net.TCPAddr); !ok || !tcp.IP.IsLoopback() {
			ln.Close()
			return fmt.Errorf("refusing to serve on %s without authentication: use an identity file or a loopback address", ln.Addr())
		}
		log.Warn("authentication is off: use an identity file to turn it on")
	}
	store, err := OpenMetadataStore(opts.MetadataPath)
	if err != nil {
		ln.Close()
		return err
	}
	defer store.Close()
	s3a := &S3ApiServer{log: log, iam: iam, region: opts.Region, accountID: accountID, metadata: store, volumes: newVolumeClient(opts.Master)}
	// The store must stay open until the background work has stopped.
	background, stop := context.WithCancel(context.WithoutCancel(ctx))
	var wg sync.WaitGroup
	wg.Go(func() { s3a.deleteGarbageRegularly(background) })
	defer wg.Wait()
	defer stop()
	return serve(ctx, log, ln, s3a.newRouter())
}

func serve(ctx context.Context, log *slog.Logger, ln net.Listener, handler http.Handler) error {
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		// No WriteTimeout: it bounds the whole response, so it would cut off
		// downloads of large objects.
		ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}

	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	log.Info("s3api listening", "addr", ln.Addr().String())

	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}

	log.Info("s3api shutting down", "timeout", shutdownTimeout)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		srv.Close()
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}

// S3ApiServer holds what the S3 handlers share.
type S3ApiServer struct {
	log       *slog.Logger
	iam       *IdentityAccessManagement // nil turns authentication off
	region    string
	accountID string
	metadata  MetadataStore
	volumes   *volumeClient
}

// handle turns h into the HTTP handler for a route: it gives the request an
// ID, authenticates it, turns errors into S3 error responses, and writes the
// access log. Every route goes through here, so none can skip authentication.
func (s3a *S3ApiServer) handle(op operation, h handlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		vars := mux.Vars(r)
		s3a.serve(w, &s3Request{
			Request: r,
			ID:      newRequestID(),
			Service: s3Service,
			Op:      op,
			Bucket:  vars["bucket"],
			Key:     vars["object"],
		}, h)
	})
}

func (s3a *S3ApiServer) serve(w http.ResponseWriter, r *s3Request, h handlerFunc) {
	start := time.Now()
	rw := &responseRecorder{ResponseWriter: w}
	rw.Header().Set("x-amz-request-id", r.ID)

	err := s3a.call(rw, r, h)
	aborted := false
	if err != nil {
		apiErr := s3a.clientError(r, err)
		// Once part of an object is sent, an XML error would be taken for
		// object data. Dropping the connection is how the client finds out.
		aborted = rw.status != 0
		switch {
		case aborted:
		case r.Service == tablesService:
			writeTablesError(rw, apiErr)
		default:
			writeError(rw, r, apiErr)
		}
	}

	var identity string
	if r.Identity != nil {
		identity = r.Identity.Name
	}
	// The query string is left out because presigned URLs carry their
	// signature in it.
	s3a.log.Info("request",
		"request_id", r.ID,
		"remote", r.RemoteAddr,
		"identity", identity,
		"method", r.Method,
		"path", r.URL.EscapedPath(),
		"op", string(r.Op),
		"status", rw.status,
		"bytes", rw.bytes,
		"duration", time.Since(start),
		"aborted", aborted,
	)
	if aborted {
		panic(http.ErrAbortHandler)
	}
}

// clientError returns what to tell the client about an error. The rest is logged,
// unless the client is gone.
func (s3a *S3ApiServer) clientError(r *s3Request, err error) *s3Error {
	var apiErr *s3Error
	known := errors.As(err, &apiErr)
	if !known {
		apiErr = errInternalError
	}
	if (!known || err != error(apiErr)) && r.Context().Err() == nil {
		s3a.log.Error("request failed", "request_id", r.ID, "error", err)
	}
	return apiErr
}

// call validates and authenticates the request and runs its handler. A panic is
// logged and returned as an error.
func (s3a *S3ApiServer) call(w http.ResponseWriter, r *s3Request, h handlerFunc) (err error) {
	defer func() {
		if p := recover(); p != nil {
			s3a.log.Error("panic", "request_id", r.ID, "panic", p, "stack", string(debug.Stack()))
			err = errInternalError
		}
	}()
	if err := r.validate(); err != nil {
		return err
	}
	if r.Service == tablesService {
		if err := r.readTablesBody(w); err != nil {
			return err
		}
	}
	if s3a.iam != nil {
		if r.Identity, r.signature, err = s3a.iam.authenticate(r.Request, r.Service, r.payloadHash(), time.Now()); err != nil {
			return err
		}
	}
	if IsTableStorage(r.Bucket) && !slices.Contains(tableStorageOperations, r.Op) {
		return errMethodNotAllowed
	}
	return h(w, r)
}

// newRequestID returns an ID in the format S3 uses: 16 uppercase hex digits.
func newRequestID() string {
	var b [8]byte
	rand.Read(b[:]) // never fails
	return fmt.Sprintf("%X", b)
}

// responseRecorder records the status and body size of a response.
type responseRecorder struct {
	http.ResponseWriter
	status int // 0 until the response header is written
	bytes  int64
}

func (rw *responseRecorder) WriteHeader(status int) {
	if rw.status == 0 && status >= 200 { // 1xx responses are not final
		rw.status = status
	}
	rw.ResponseWriter.WriteHeader(status)
}

func (rw *responseRecorder) Write(b []byte) (int, error) {
	if rw.status == 0 {
		rw.status = http.StatusOK
	}
	n, err := rw.ResponseWriter.Write(b)
	rw.bytes += int64(n)
	return n, err
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (rw *responseRecorder) Unwrap() http.ResponseWriter { return rw.ResponseWriter }
