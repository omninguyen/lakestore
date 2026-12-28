package s3api

import (
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"hash"
	"hash/crc32"
	"hash/crc64"
	"net/http"
	"strings"
)

// Checksum is a checksum of all the data of an object.
type Checksum struct {
	Algorithm string `json:"algorithm"` // such as CRC32
	Value     string `json:"value"`     // in base64
}

const defaultChecksum = "CRC64NVME"

// checksumAlgorithms has the algorithms of S3, except for the XXHash ones.
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html
var checksumAlgorithms = map[string]func() hash.Hash{
	"CRC32":         func() hash.Hash { return crc32.NewIEEE() },
	"CRC32C":        func() hash.Hash { return crc32.New(castagnoli) },
	defaultChecksum: func() hash.Hash { return crc64.New(crc64NVMETable) },
	"MD5":           md5.New,
	"SHA1":          sha1.New,
	"SHA256":        sha256.New,
	"SHA512":        sha512.New,
}

var (
	castagnoli     = crc32.MakeTable(crc32.Castagnoli)
	crc64NVMETable = crc64.MakeTable(0x9a6c9329ac4bc9b5)
)

var errMultipleChecksums = invalidRequest("Expecting a single x-amz-checksum- header. Multiple checksum Types are not allowed.")

// checksumVerifier computes the checksum of the data written to it.
type checksumVerifier struct {
	hash.Hash
	algorithm string
	want      string // empty if the client sent no checksum before the data
	trailer   string // name of the header with the checksum after the data, if any
}

// newChecksumVerifier returns a verifier for the checksum in the headers of an
// upload. S3 also stores a checksum if there is none; its algorithm is given.
func newChecksumVerifier(h http.Header, algorithm string) (*checksumVerifier, error) {
	v := &checksumVerifier{algorithm: algorithm}
	for name := range h {
		algorithm, ok := strings.CutPrefix(name, "X-Amz-Checksum-")
		if !ok || algorithm == "Algorithm" { // MinIO clients only name the algorithm
			continue
		}
		if v.want != "" {
			return nil, errMultipleChecksums
		}
		v.algorithm, v.want = strings.ToUpper(algorithm), h.Get(name)
		if err := v.checkValue(); err != nil {
			return nil, err
		}
	}
	if trailer := strings.ToLower(h.Get("X-Amz-Trailer")); trailer != "" {
		if v.want != "" {
			return nil, errMultipleChecksums
		}
		algorithm, ok := strings.CutPrefix(trailer, "x-amz-checksum-")
		v.trailer, v.algorithm = trailer, strings.ToUpper(algorithm)
		if !ok || checksumAlgorithms[v.algorithm] == nil {
			return nil, errNotImplemented
		}
	}
	if algorithm := h.Get("X-Amz-Sdk-Checksum-Algorithm"); algorithm != "" {
		if v.want == "" && v.trailer == "" {
			return nil, invalidRequest("x-amz-sdk-checksum-algorithm specified, but no corresponding x-amz-checksum-* or x-amz-trailer headers were found.")
		}
		if !strings.EqualFold(algorithm, v.algorithm) {
			return nil, v.badDigest()
		}
	}
	v.Hash = checksumAlgorithms[v.algorithm]()
	return v, nil
}

// checkValue checks the format of the checksum from the client.
func (v *checksumVerifier) checkValue() error {
	newHash := checksumAlgorithms[v.algorithm]
	if newHash == nil {
		return errNotImplemented
	}
	sum, err := base64.StdEncoding.Strict().DecodeString(v.want)
	if err != nil || len(sum) != newHash().Size() {
		return invalidRequest("Value for x-amz-checksum-" + strings.ToLower(v.algorithm) + " header is invalid.")
	}
	return nil
}

// verify returns the checksum of the data, unless the client sent another one,
// possibly in the trailer of the request.
func (v *checksumVerifier) verify(trailer http.Header) (*Checksum, error) {
	if v.trailer != "" {
		v.want = trailer.Get(v.trailer)
		if err := v.checkValue(); err != nil {
			return nil, err
		}
	}
	sum := base64.StdEncoding.EncodeToString(v.Sum(nil))
	if v.want != "" && v.want != sum {
		return nil, v.badDigest()
	}
	return &Checksum{Algorithm: v.algorithm, Value: sum}, nil
}

func (v *checksumVerifier) badDigest() error {
	return &s3Error{errBadDigest.Code, "The " + v.algorithm + " you specified did not match the calculated checksum.", errBadDigest.Status}
}

func setChecksum(h http.Header, checksum *Checksum) {
	if checksum != nil {
		h.Set("x-amz-checksum-"+strings.ToLower(checksum.Algorithm), checksum.Value)
		h.Set("x-amz-checksum-type", "FULL_OBJECT")
	}
}
