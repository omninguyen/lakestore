// Command putobject stores a file as an object, so that reading can be tried
// while the gateway has no PutObject. With LevelDB, the gateway must not be
// running: only one process can open the store.
package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"os"
	"time"

	"github.com/omninguyen/lakestore/lake/s3api"
	_ "github.com/omninguyen/lakestore/lake/s3api/leveldb"
)

func main() {
	metadata := flag.String("metadata", "deploy/s3api/metadata.json", "path to the metadata configuration")
	master := flag.String("master", "127.0.0.1:9333", "address of the SeaweedFS master")
	chunkSize := flag.Int64("chunk", 8<<20, "size of a chunk in bytes")
	contentType := flag.String("type", "", "Content-Type of the object")
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "usage: putobject [flags] <file> <bucket> <key>")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() != 3 || *chunkSize <= 0 {
		flag.Usage()
		os.Exit(2)
	}
	object, err := put(*metadata, *master, *chunkSize, *contentType, flag.Arg(0), flag.Arg(1), flag.Arg(2))
	if err != nil {
		fmt.Fprintln(os.Stderr, "putobject:", err)
		os.Exit(1)
	}
	fmt.Printf("%s/%s: %d bytes in %d chunks, ETag %s\n", flag.Arg(1), flag.Arg(2), object.Size, len(object.Chunks), object.ETag)
}

func put(metadata, master string, chunkSize int64, contentType, path, bucket, key string) (*s3api.ObjectMetadata, error) {
	ctx := context.Background()
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	store, err := s3api.OpenMetadataStore(metadata)
	if err != nil {
		return nil, err
	}
	defer store.Close()
	if err := store.CreateBucket(ctx, bucket); err != nil && !errors.Is(err, s3api.ErrBucketAlreadyOwnedByYou) {
		return nil, err
	}

	object := &s3api.ObjectMetadata{LastModified: time.Now().UTC()}
	if contentType != "" {
		object.Headers = map[string]string{"Content-Type": contentType}
	}
	sum := md5.New()
	for {
		data, err := io.ReadAll(io.LimitReader(file, chunkSize))
		if err != nil {
			return nil, err
		}
		if len(data) == 0 {
			break
		}
		fid, err := upload(master, data)
		if err != nil {
			return nil, err
		}
		sum.Write(data)
		object.Size += int64(len(data))
		object.Chunks = append(object.Chunks, s3api.Chunk{FileID: fid, Size: int64(len(data))})
	}
	object.ETag = hex.EncodeToString(sum.Sum(nil))
	return object, store.PutObject(ctx, bucket, key, object, nil)
}

// upload stores data on a volume server and returns its file ID.
func upload(master string, data []byte) (string, error) {
	resp, err := http.Get("http://" + master + "/dir/assign")
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var assigned struct{ Fid, PublicURL, Error string }
	if err := json.NewDecoder(resp.Body).Decode(&assigned); err != nil {
		return "", err
	}
	if assigned.Error != "" {
		return "", fmt.Errorf("assign: %s", assigned.Error)
	}

	// Volume servers compress what looks like text, which RDMA could not read.
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	part, err := form.CreatePart(textproto.MIMEHeader{
		"Content-Disposition": {`form-data; name="file"; filename="chunk"`},
		"Content-Type":        {"application/octet-stream"},
	})
	if err != nil {
		return "", err
	}
	part.Write(data)
	form.Close()
	resp, err = http.Post("http://"+assigned.PublicURL+"/"+assigned.Fid, form.FormDataContentType(), &body)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		message, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return "", fmt.Errorf("upload %s: status %d: %s", assigned.Fid, resp.StatusCode, message)
	}
	return assigned.Fid, nil
}
