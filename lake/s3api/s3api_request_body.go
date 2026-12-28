package s3api

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"io"
	"strings"
)

// verifiedBody returns the request body. If the client signed the hash of the
// body, reading it to the end fails unless the hash is right. The signature
// alone does not cover the body.
func (r *s3Request) verifiedBody() (io.Reader, error) {
	want := r.Header.Get("X-Amz-Content-Sha256")
	if want == "" || want == unsignedPayload {
		return r.Body, nil
	}
	if strings.HasPrefix(want, "STREAMING-") {
		return nil, errNotImplemented
	}
	sum, err := hex.DecodeString(want)
	if err != nil || len(sum) != sha256.Size {
		return nil, errInvalidContentSHA256
	}
	return &sha256Verifier{r: r.Body, hash: sha256.New(), want: sum}, nil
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
