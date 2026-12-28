package s3api

import (
	"encoding/base64"
	"testing"
)

func checksumOf(algorithm, data string) *Checksum {
	h := checksumAlgorithms[algorithm]()
	h.Write([]byte(data))
	return &Checksum{Algorithm: algorithm, Value: base64.StdEncoding.EncodeToString(h.Sum(nil))}
}

func TestCombineCRCs(t *testing.T) {
	data := randomData(200_000)
	for algorithm := range crcPolynomials {
		for _, sizes := range [][]int{{0}, {1}, {200_000}, {1, 1}, {0, 5, 0}, {65536, 65536, 1}, {3, 100_000, 77, 3, 3, 99_000}} {
			var parts []*PartMetadata
			offset := 0
			for _, size := range sizes {
				parts = append(parts, &PartMetadata{Size: int64(size), Checksum: checksumOf(algorithm, data[offset:offset+size])})
				offset += size
			}
			want := checksumOf(algorithm, data[:offset]).Value
			if got, err := combineCRCs(algorithm, parts); err != nil || got != want {
				t.Errorf("%s of %v: %s, %v; want %s", algorithm, sizes, got, err, want)
			}
		}
	}
	for _, value := range []string{"", "AAAAAA", "AAAAAAAAAAA="} {
		if got, err := combineCRCs("CRC32", []*PartMetadata{{Checksum: &Checksum{"CRC32", value}}}); err == nil {
			t.Errorf("CRC32 from %q: %s", value, got)
		}
	}
}
