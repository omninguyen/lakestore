package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"time"
)

const (
	readHeaderTimeout = 10 * time.Second
	idleTimeout       = 120 * time.Second
	shutdownTimeout   = 30 * time.Second
)

// run serves the S3 API on addr until ctx is cancelled, then lets requests in
// flight finish.
func run(ctx context.Context, log *slog.Logger, addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	if tcp, ok := ln.Addr().(*net.TCPAddr); ok && !tcp.IP.IsLoopback() {
		log.Warn("requests are not authenticated: anyone who can reach this address has access", "addr", ln.Addr().String())
	}
	return serve(ctx, log, ln, NewS3ApiServer(log))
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

// S3ApiServer is the HTTP handler for the S3 API.
type S3ApiServer struct {
	log      *slog.Logger
	handlers map[operation]handlerFunc
}

func NewS3ApiServer(log *slog.Logger) *S3ApiServer {
	s3a := &S3ApiServer{log: log}
	s3a.handlers = map[operation]handlerFunc{
		opGetObject: s3a.GetObjectHandler,
	}
	return s3a
}

// ServeHTTP gives the request an ID, routes it, turns errors into S3 error
// responses, and writes the access log.
func (s3a *S3ApiServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	req := &s3Request{Request: r, ID: newRequestID()}
	rw := &responseRecorder{ResponseWriter: w}
	rw.Header().Set("x-amz-request-id", req.ID)

	err := s3a.dispatch(rw, req)
	aborted := false
	if err != nil {
		var apiErr *s3Error
		if !errors.As(err, &apiErr) {
			s3a.log.Error("request failed", "request_id", req.ID, "error", err)
			apiErr = errInternalError
		}
		// Once part of an object is sent, an XML error would be taken for
		// object data. Dropping the connection is how the client finds out.
		aborted = rw.status != 0
		if !aborted {
			writeError(rw, req, apiErr)
		}
	}

	// The query string is left out because presigned URLs carry their
	// signature in it.
	s3a.log.Info("request",
		"request_id", req.ID,
		"remote", r.RemoteAddr,
		"method", r.Method,
		"path", r.URL.EscapedPath(),
		"op", string(req.Op),
		"status", rw.status,
		"bytes", rw.bytes,
		"duration", time.Since(start),
		"aborted", aborted,
	)
	if aborted {
		panic(http.ErrAbortHandler)
	}
}

// dispatch routes the request and runs its handler. A panic in the handler is
// logged and returned as an error.
func (s3a *S3ApiServer) dispatch(w http.ResponseWriter, r *s3Request) (err error) {
	defer func() {
		if p := recover(); p != nil {
			s3a.log.Error("panic", "request_id", r.ID, "panic", p, "stack", string(debug.Stack()))
			err = errInternalError
		}
	}()
	if err := r.route(); err != nil {
		return err
	}
	handler, ok := s3a.handlers[r.Op]
	if !ok {
		return errNotImplemented
	}
	return handler(w, r)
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
