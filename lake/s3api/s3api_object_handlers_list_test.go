package s3api

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// addObjects adds empty objects to a new bucket.
func (g *testGateway) addObjects(t *testing.T, bucket string, keys ...string) {
	t.Helper()
	if err := g.store.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		object := &ObjectMetadata{ETag: "d41d8cd98f00b204e9800998ecf8427e", LastModified: testModified}
		if err := g.store.PutObject(t.Context(), bucket, key, object, nil); err != nil {
			t.Fatal(err)
		}
	}
}

// The keys are those of the examples in the API reference.
func TestListObjects(t *testing.T) {
	g := newTestGateway(t)
	g.addObjects(t, "photos", "sample.jpg", "photos/2006/January/sample.jpg", "photos/2006/February/sample2.jpg",
		"photos/2006/February/sample3.jpg", "photos/2006/February/sample4.jpg")
	object := func(key string) string {
		return "<Contents><Key>" + key + "</Key><LastModified>" + formatTime(testModified) + "</LastModified><ETag>&#34;d41d8cd98f00b204e9800998ecf8427e&#34;</ETag><Size>0</Size><StorageClass>STANDARD</StorageClass></Contents>"
	}
	prefix := func(prefix string) string {
		return "<CommonPrefixes><Prefix>" + prefix + "</Prefix></CommonPrefixes>"
	}
	february := object("photos/2006/February/sample2.jpg") + object("photos/2006/February/sample3.jpg") + object("photos/2006/February/sample4.jpg")
	token := continuationToken

	for _, tt := range []struct{ query, want string }{
		{"list-type=2", "<Prefix></Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>" +
			february + object("photos/2006/January/sample.jpg") + object("sample.jpg") + "<KeyCount>5</KeyCount>"},
		{"list-type=2&delimiter=/", "<Prefix></Prefix><Delimiter>/</Delimiter><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>" +
			object("sample.jpg") + prefix("photos/") + "<KeyCount>2</KeyCount>"},
		{"list-type=2&prefix=photos/2006/&delimiter=/", "<Prefix>photos/2006/</Prefix><Delimiter>/</Delimiter><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>" +
			prefix("photos/2006/February/") + prefix("photos/2006/January/") + "<KeyCount>2</KeyCount>"},
		{"list-type=2&prefix=photos/2006/&delimiter=/&max-keys=1", "<Prefix>photos/2006/</Prefix><Delimiter>/</Delimiter><MaxKeys>1</MaxKeys><IsTruncated>true</IsTruncated>" +
			prefix("photos/2006/February/") + "<KeyCount>1</KeyCount><NextContinuationToken>" + token("photos/2006/February/") + "</NextContinuationToken>"},
		{"list-type=2&prefix=photos/2006/&delimiter=/&max-keys=1&continuation-token=" + token("photos/2006/February/"),
			"<Prefix>photos/2006/</Prefix><Delimiter>/</Delimiter><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated>" +
				prefix("photos/2006/January/") + "<KeyCount>1</KeyCount><ContinuationToken>" + token("photos/2006/February/") + "</ContinuationToken>"},
		{"list-type=2&start-after=photos/2006/January&delimiter=/", "<Prefix></Prefix><Delimiter>/</Delimiter><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>" +
			object("sample.jpg") + "<KeyCount>1</KeyCount><StartAfter>photos/2006/January</StartAfter>"},
		{"list-type=2&start-after=a&fetch-owner=true&continuation-token=" + token("photos/2006/January"), "<Prefix></Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>" +
			object("photos/2006/January/sample.jpg") + object("sample.jpg") + "<KeyCount>2</KeyCount><StartAfter>a</StartAfter><ContinuationToken>" + token("photos/2006/January") + "</ContinuationToken>"},
		{"list-type=2&start-after=photos/2006/January&continuation-token=&max-keys=5000", "<Prefix></Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>" +
			object("photos/2006/January/sample.jpg") + object("sample.jpg") + "<KeyCount>2</KeyCount><StartAfter>photos/2006/January</StartAfter><ContinuationToken></ContinuationToken>"},
		{"list-type=2&max-keys=0", "<Prefix></Prefix><MaxKeys>0</MaxKeys><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount>"},
		{"list-type=2&prefix=x&x-id=ListObjectsV2", "<Prefix>x</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount>"},

		{"", "<Prefix></Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>" +
			february + object("photos/2006/January/sample.jpg") + object("sample.jpg") + "<Marker></Marker>"},
		{"max-keys=1&marker=photos/2006/January", "<Prefix></Prefix><MaxKeys>1</MaxKeys><IsTruncated>true</IsTruncated>" +
			object("photos/2006/January/sample.jpg") + "<Marker>photos/2006/January</Marker>"},
		{"max-keys=1&delimiter=/", "<Prefix></Prefix><Delimiter>/</Delimiter><MaxKeys>1</MaxKeys><IsTruncated>true</IsTruncated>" +
			prefix("photos/") + "<Marker></Marker><NextMarker>photos/</NextMarker>"},
		{"max-keys=1&delimiter=/&marker=photos/", "<Prefix></Prefix><Delimiter>/</Delimiter><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated>" +
			object("sample.jpg") + "<Marker>photos/</Marker>"},
	} {
		for _, path := range []string{"/photos?", "/photos/?"} {
			resp, body := g.do(t, "GET", path+tt.query)
			want := xml.Header + `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>photos</Name>` + tt.want + "</ListBucketResult>"
			if resp.StatusCode != http.StatusOK || body != want {
				t.Errorf("%s%s: status %d\n got %s\nwant %s", path, tt.query, resp.StatusCode, body, want)
			}
		}
	}

	for _, tt := range []struct{ uri, code string }{
		{"/other?list-type=2", "NoSuchBucket"},
		{"/other", "NoSuchBucket"},
		{"/other?max-keys=0", "NoSuchBucket"},
		{"/photos?list-type=2&max-keys=x", "InvalidArgument"},
		{"/photos?max-keys=-1", "InvalidArgument"},
		{"/photos?max-keys=2147483648", "InvalidArgument"},
		{"/photos?encoding-type=base64", "InvalidArgument"},
		{"/photos?list-type=2&continuation-token=photos/", "InvalidArgument"},
		{"/photos?list-type=2&continuation-token=_w", "InvalidArgument"}, // not UTF-8
		{"/photos?prefix=%ff", "InvalidURI"},
		{"/photos?list-type=2&delimiter=%ff", "InvalidURI"},
		{"/photos?marker=%ff", "InvalidURI"},
		{"/photos?list-type=2&start-after=%ff", "InvalidURI"},
	} {
		if resp, body := g.do(t, "GET", tt.uri); !strings.Contains(body, "<Code>"+tt.code+"<") {
			t.Errorf("%s: status %d, %s", tt.uri, resp.StatusCode, body)
		}
	}
	for _, uri := range []string{"/photos", "/photos?list-type=2"} {
		if _, body := g.do(t, "GET", uri, "x-amz-expected-bucket-owner", "1"); !strings.Contains(body, "NotImplemented") {
			t.Errorf("%s with an expected owner: %s", uri, body)
		}
	}
}

func TestListObjectsChecksum(t *testing.T) {
	g := newTestGateway(t)
	g.addObjects(t, "sums")
	for key, value := range map[string]string{"parts": "AAAAAA==-2", "whole": "AAAAAA=="} {
		object := &ObjectMetadata{ETag: "e", LastModified: testModified, Checksum: &Checksum{"CRC32C", value}}
		if err := g.store.PutObject(t.Context(), "sums", key, object, nil); err != nil {
			t.Fatal(err)
		}
	}
	_, body := g.do(t, "GET", "/sums?list-type=2")
	for _, want := range []string{"<ChecksumAlgorithm>CRC32C</ChecksumAlgorithm><ChecksumType>COMPOSITE<", "<ChecksumAlgorithm>CRC32C</ChecksumAlgorithm><ChecksumType>FULL_OBJECT<"} {
		if !strings.Contains(body, want) {
			t.Errorf("%s: no %s", body, want)
		}
	}
}

func TestListEncodedKeys(t *testing.T) {
	g := newTestGateway(t)
	// The first is the example in the API reference.
	keys := []string{"test_file(3).png", "a+b c%2F/ảnh*~", "\x01\n\r<&>/x", "%zz"}
	g.addObjects(t, "odd", keys...)
	slices.Sort(keys)
	for _, uri := range []string{"/odd?encoding-type=url", "/odd?encoding-type=url&list-type=2"} {
		_, body := g.do(t, "GET", uri)
		if !strings.Contains(body, "<EncodingType>url</EncodingType>") || !strings.Contains(body, "<Key>test_file%283%29.png</Key>") || !strings.Contains(body, "/%E1%BA%A3nh") {
			t.Errorf("%s: %s", uri, body)
		}
		var result listObjectsV2Result
		if err := xml.Unmarshal([]byte(body), &result); err != nil {
			t.Fatalf("%s: %v", uri, err)
		}
		for name, decode := range map[string]func(string) (string, error){"path": url.PathUnescape, "query": url.QueryUnescape} {
			var got []string
			for _, object := range result.Contents {
				key, err := decode(object.Key)
				if err != nil {
					t.Error(err)
				}
				got = append(got, key)
			}
			if !slices.Equal(got, keys) {
				t.Errorf("%s, decoded as a %s: %q, want %q", uri, name, got, keys)
			}
		}
	}

	// Every element with a key, or a part of one.
	for _, tt := range []struct{ query, want string }{
		{"list-type=2&start-after=%01%0B", "<StartAfter>%01%0B</StartAfter>"},
		{"list-type=2", "<Prefix>%01%0A</Prefix><Delimiter>%0D</Delimiter>"},
		{"list-type=2", "<CommonPrefixes><Prefix>%01%0A%0D</Prefix></CommonPrefixes>"},
		{"marker=%01%0B", "<Marker>%01%0B</Marker>"},
	} {
		if _, body := g.do(t, "GET", "/odd?encoding-type=url&prefix=%01%0A&delimiter=%0D&"+tt.query); !strings.Contains(body, tt.want) {
			t.Errorf("%s: %s, want %s", tt.query, body, tt.want)
		}
	}
	if _, body := g.do(t, "GET", "/odd?encoding-type=url&delimiter=%0D&max-keys=1"); !strings.Contains(body, "<NextMarker>%01%0A%0D</NextMarker>") {
		t.Errorf("the first page: %s", body)
	}
}

func TestListObjectsSDK(t *testing.T) {
	g := newTestGateway(t)
	var want []string
	for i := range 2345 {
		want = append(want, fmt.Sprintf("dir%d/ảnh+%05d", i/1000, i))
	}
	g.addObjects(t, "many", want...)
	client := g.signedClient(t)
	bucket := aws.String("many")

	var got, prefixes []string
	pages := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{Bucket: bucket})
	for pages.HasMorePages() {
		page, err := pages.NextPage(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if int(*page.KeyCount) != len(page.Contents) {
			t.Errorf("KeyCount %d on a page of %d", *page.KeyCount, len(page.Contents))
		}
		for _, object := range page.Contents {
			got = append(got, *object.Key)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("listed %d objects, want %d", len(got), len(want))
	}
	pages = s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{Bucket: bucket, Delimiter: aws.String("/"), MaxKeys: aws.Int32(1)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, prefix := range page.CommonPrefixes {
			prefixes = append(prefixes, *prefix.Prefix)
		}
	}
	if !slices.Equal(prefixes, []string{"dir0/", "dir1/", "dir2/"}) {
		t.Errorf("common prefixes: %q", prefixes)
	}

	got = nil
	for marker := aws.String(""); marker != nil; {
		page, err := client.ListObjects(t.Context(), &s3.ListObjectsInput{Bucket: bucket, Marker: marker})
		if err != nil {
			t.Fatal(err)
		}
		marker = nil
		for _, object := range page.Contents {
			got = append(got, *object.Key)
			if *page.IsTruncated {
				marker = object.Key
			}
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("ListObjects listed %d objects, want %d", len(got), len(want))
	}
	var missing *types.NoSuchBucket
	if _, err := client.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{Bucket: aws.String("other")}); !errors.As(err, &missing) {
		t.Errorf("ListObjectsV2 of a missing bucket: %v", err)
	}
}
