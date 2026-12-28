package s3api

import (
	"bufio"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// Values of x-amz-content-sha256 for a body in the aws-chunked encoding.
const (
	streamingPayload         = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	streamingPayloadTrailer  = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
	streamingUnsignedTrailer = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
)

const (
	minChunkLength   = 8 << 10 // of all chunks but the last one with data
	maxTrailerLength = 4 << 10
	trailerSignature = "x-amz-trailer-signature"
)

// isStreaming reports whether the body is in the aws-chunked encoding.
func isStreaming(h http.Header) bool {
	return strings.HasPrefix(h.Get("X-Amz-Content-Sha256"), "STREAMING-")
}

// objectBody returns the data of an upload and its size. The data is only known
// to be right once reading it has ended with io.EOF.
func (r *s3Request) objectBody(w http.ResponseWriter) (io.Reader, int64, error) {
	kind, trailer := r.Header.Get("X-Amz-Content-Sha256"), r.Header.Get("X-Amz-Trailer")
	if strings.HasSuffix(kind, "-TRAILER") != (trailer != "") {
		return nil, 0, invalidRequest("x-amz-trailer and x-amz-content-sha256 must either both or neither announce a trailer.")
	}
	if !isStreaming(r.Header) {
		body, err := r.verifiedBody(w)
		if err == nil && r.Header.Get("Content-Length") == "" { // Go takes it for 0
			err = errMissingContentLength
		}
		return body, r.ContentLength, err
	}
	if !slices.Contains([]string{streamingPayload, streamingPayloadTrailer, streamingUnsignedTrailer}, kind) {
		return nil, 0, errNotImplemented // Signature Version 4A
	}
	size, err := strconv.ParseUint(r.Header.Get("X-Amz-Decoded-Content-Length"), 10, 63)
	if err != nil {
		return nil, 0, errMissingContentLength
	}
	body := &chunkedReader{
		body:    bufio.NewReaderSize(r.timedBody(w), 64<<10),
		hash:    sha256.New(),
		trailer: trailer,
		request: r.Request,
	}
	if r.signature != nil && kind != streamingUnsignedTrailer {
		body.signature, body.previous = r.signature, r.signature.signature
	}
	return body, int64(size), nil
}

// chunkedReader decodes a body in the aws-chunked encoding:
//
//	<length in hex>;chunk-signature=<signature>\r\n
//	<data>\r\n
//	...
//	0;chunk-signature=<signature>\r\n
//	<name>:<value>\r\n
//	x-amz-trailer-signature:<signature>\r\n
//	\r\n
//
// Each signature covers the one before it, starting with that of the request.
// Without signatures, their parts are missing, and the same goes for a trailer.
// The trailer is made available as that of the request.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-streaming.html
// https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-streaming-trailers.html
type chunkedReader struct {
	body    *bufio.Reader
	trailer string // name, empty if there is none
	request *http.Request

	signature *signatureV4 // nil if there is nothing to verify
	previous  string       // signature
	want      string       // signature of the current chunk
	hash      hash.Hash    // of the current chunk

	left  int64 // of the current chunk
	short bool  // whether only the last chunk may have this length
	err   error
}

func (c *chunkedReader) Read(p []byte) (int, error) {
	if c.err == nil && c.left == 0 {
		c.err = c.startChunk()
	}
	if c.err != nil || len(p) == 0 {
		return 0, c.err
	}
	n, err := c.body.Read(p[:min(int64(len(p)), c.left)])
	c.left -= int64(n)
	if c.signature != nil {
		c.hash.Write(p[:n])
	}
	if err != nil {
		c.err = truncated(err)
	} else if c.left == 0 {
		c.err = c.endChunk()
	}
	return n, c.err
}

// startChunk reads up to the data of the next chunk. After the last chunk, it
// returns io.EOF.
func (c *chunkedReader) startChunk() error {
	line, err := c.readLine()
	if err != nil {
		return err
	}
	length, extension, _ := strings.Cut(line, ";")
	n, err := strconv.ParseUint(length, 16, 63)
	if err != nil {
		return errMalformedChunk
	}
	if c.short && n > 0 {
		return errInvalidChunkSize
	}
	c.left, c.short = int64(n), n < minChunkLength
	c.want = strings.TrimPrefix(extension, "chunk-signature=")
	if n > 0 {
		return nil
	}
	if err := c.verify("AWS4-HMAC-SHA256-PAYLOAD", emptySHA256, hex.EncodeToString(c.hash.Sum(nil))); err != nil {
		return err
	}
	return c.readTrailer()
}

func (c *chunkedReader) endChunk() error {
	line, err := c.readLine()
	if err != nil {
		return err
	}
	if line != "" {
		return errMalformedChunk
	}
	sum := hex.EncodeToString(c.hash.Sum(nil))
	c.hash.Reset()
	return c.verify("AWS4-HMAC-SHA256-PAYLOAD", emptySHA256, sum)
}

// readTrailer reads the rest of the body and returns io.EOF if it is right.
// Clients end the lines in different ways, and some add empty ones.
func (c *chunkedReader) readTrailer() error {
	rest, err := io.ReadAll(io.LimitReader(c.body, maxTrailerLength+1))
	if err != nil {
		return err
	}
	if len(rest) > maxTrailerLength {
		return errMalformedTrailer
	}
	header := make(http.Header)
	for line := range strings.Lines(string(rest)) {
		if line = strings.TrimSpace(line); line == "" {
			continue
		}
		name, value, _ := strings.Cut(line, ":")
		if !strings.EqualFold(name, c.trailer) && !strings.EqualFold(name, trailerSignature) || header.Get(name) != "" {
			return errMalformedTrailer
		}
		header.Set(name, strings.TrimSpace(value))
	}
	if c.trailer != "" {
		value := header.Get(c.trailer)
		if value == "" {
			return errMalformedTrailer
		}
		sum := sha256.Sum256([]byte(strings.ToLower(c.trailer) + ":" + value + "\n"))
		c.want = header.Get(trailerSignature)
		if err := c.verify("AWS4-HMAC-SHA256-TRAILER", hex.EncodeToString(sum[:])); err != nil {
			return err
		}
	}
	c.request.Trailer = header
	return io.EOF
}

// verify checks the signature of a chunk or of the trailer.
func (c *chunkedReader) verify(algorithm string, hashes ...string) error {
	if c.signature == nil {
		return nil
	}
	signature := c.signature.sign(algorithm, append([]string{c.previous}, hashes...)...)
	if !hmac.Equal([]byte(c.want), []byte(signature)) {
		return errSignatureDoesNotMatch
	}
	c.previous = signature
	return nil
}

func (c *chunkedReader) readLine() (string, error) {
	line, err := c.body.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		return "", errMalformedChunk
	}
	if err != nil {
		return "", truncated(err)
	}
	return strings.TrimRight(string(line), "\r\n"), nil
}

// truncated returns the error for a body that ends too early.
func truncated(err error) error {
	if err == io.EOF {
		return errIncompleteBody
	}
	return err
}

// withoutAWSChunked removes aws-chunked from a Content-Encoding. It is only the
// encoding of the request, and not that of the object.
func withoutAWSChunked(encoding string) string {
	var kept []string
	for name := range strings.SplitSeq(encoding, ",") {
		if name = strings.TrimSpace(name); name != "" && !strings.EqualFold(name, "aws-chunked") {
			kept = append(kept, name)
		}
	}
	return strings.Join(kept, ",")
}
