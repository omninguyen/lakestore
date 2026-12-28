package s3api

import (
	"encoding/base64"
	"fmt"
	"hash/crc32"
)

// crcPolynomials are those of the CRCs of S3, in reversed bit order.
var crcPolynomials = map[string]uint64{
	"CRC32":         crc32.IEEE,
	"CRC32C":        crc32.Castagnoli,
	defaultChecksum: crc64NVMEPolynomial,
}

// combineCRCs returns the CRC of an object from those of its parts, without
// reading the data again.
//
// A CRC is the remainder of the data as a polynomial over GF(2). To append n
// bytes is to multiply by x^8n and to add the CRC of these bytes. How the CRCs
// here start and end does not change that.
func combineCRCs(algorithm string, parts []*PartMetadata) (string, error) {
	poly, size := crcPolynomials[algorithm], checksumAlgorithms[algorithm]().Size()
	one := uint64(1) << (8*size - 1) // the first bit is the highest power of x
	multiply := func(a, b uint64) uint64 {
		product := uint64(0)
		for bit := one; bit != 0; bit >>= 1 {
			if a&bit != 0 {
				product ^= b
			}
			carry := b & 1
			b >>= 1 // times x
			if carry != 0 {
				b ^= poly
			}
		}
		return product
	}

	crc := uint64(0)
	shifts := make(map[int64]uint64) // by size, which is the same for most parts
	for _, part := range parts {
		sum, err := base64.StdEncoding.DecodeString(part.Checksum.Value)
		if err != nil || len(sum) != size {
			return "", fmt.Errorf("part %d has the %s %q", part.Number, algorithm, part.Checksum.Value)
		}
		shift, ok := shifts[part.Size]
		if !ok {
			shift = one
			for n, square := part.Size, one>>8; n > 0; n >>= 1 {
				if n&1 != 0 {
					shift = multiply(shift, square)
				}
				square = multiply(square, square)
			}
			shifts[part.Size] = shift
		}
		crc = multiply(crc, shift)
		for i, b := range sum {
			crc ^= uint64(b) << (8 * (size - 1 - i))
		}
	}
	sum := make([]byte, size)
	for i := range sum {
		sum[i] = byte(crc >> (8 * (size - 1 - i)))
	}
	return base64.StdEncoding.EncodeToString(sum), nil
}
