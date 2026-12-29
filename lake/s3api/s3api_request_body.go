package s3api

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"net/http"
	"os"
	"time"
)

// verifiedBody returns the request body. If the client signed the hash of the
// body, reading it to the end fails unless the hash is right. The signature
// alone does not cover the body.
func (r *s3Request) verifiedBody(w http.ResponseWriter) (io.Reader, error) {
	body := r.timedBody(w)
	want := r.Header.Get("X-Amz-Content-Sha256")
	if want == "" || want == unsignedPayload {
		return body, nil
	}
	if isStreaming(r.Header) {
		return nil, errNotImplemented
	}
	decode := hex.DecodeString
	if r.Service == tablesService && len(want) == base64.StdEncoding.EncodedLen(sha256.Size) {
		decode = base64.StdEncoding.DecodeString // as clients of Iceberg in Java send it
	}
	sum, err := decode(want)
	if err != nil || len(sum) != sha256.Size {
		return nil, errInvalidContentSHA256
	}
	return &sha256Verifier{r: body, hash: sha256.New(), want: sum}, nil
}

// bodyTimeout is how long to wait for a client that has stopped sending.
var bodyTimeout = 30 * time.Second

// timedBody returns the request body as the client sends it.
func (r *s3Request) timedBody(w http.ResponseWriter) io.Reader {
	return &bodyReader{r.Body, http.NewResponseController(w)}
}

// bodyReader reads a request body and turns failures into S3 errors.
type bodyReader struct {
	body io.Reader
	conn *http.ResponseController
}

func (b *bodyReader) Read(p []byte) (int, error) {
	// This fails without a connection that has deadlines, as in some tests.
	b.conn.SetReadDeadline(time.Now().Add(bodyTimeout))
	n, err := b.body.Read(p)
	switch {
	case err == io.EOF:
		// The server is reading now, to notice when the client leaves.
		b.conn.SetReadDeadline(time.Time{})
	case errors.Is(err, os.ErrDeadlineExceeded):
		err = errRequestTimeout
	case err != nil:
		err = errIncompleteBody
	}
	return n, err
}

type sha256Verifier struct {
	r    io.Reader
	hash hash.Hash
	want []byte
}

func (v *sha256Verifier) Read(p []byte) (int, error) {
	n, err := v.r.Read(p)
	v.hash.Write(p[:n])
	if err == io.EOF && !bytes.Equal(v.hash.Sum(nil), v.want) {
		err = errContentSHA256Mismatch
	}
	return n, err
}
