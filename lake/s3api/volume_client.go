package s3api

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// chunkRange is the part of a chunk that a request needs.
type chunkRange struct {
	Chunk
	offset, length int64
}

// chunkRanges returns where to read length bytes of an object from offset on.
func chunkRanges(chunks []Chunk, offset, length int64) []chunkRange {
	var ranges []chunkRange
	for _, chunk := range chunks {
		if length == 0 {
			break
		}
		if offset >= chunk.Size {
			offset -= chunk.Size
			continue
		}
		n := min(length, chunk.Size-offset)
		ranges = append(ranges, chunkRange{chunk, offset, n})
		offset = 0
		length -= n
	}
	return ranges
}

// volumeClient reads and writes chunks on SeaweedFS volume servers over HTTP.
type volumeClient struct {
	master    string // host:port
	http      *http.Client
	chunkSize int64
	buffers   sync.Pool // of *[]byte with chunkSize bytes

	mu        sync.Mutex
	locations map[string][]string // host:port of the servers with a volume, by volume ID
}

func newVolumeClient(master string) *volumeClient {
	return &volumeClient{
		master:    master,
		chunkSize: defaultChunkSize,
		http: &http.Client{Transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
			ResponseHeaderTimeout: 10 * time.Second,
			IdleConnTimeout:       90 * time.Second,
			MaxIdleConnsPerHost:   100, // all requests go to a few servers
			DisableCompression:    true,
		}},
		locations: make(map[string][]string),
	}
}

// open returns a reader for part of a chunk, once its first byte has arrived.
// It tries each server that has the volume, and asks the master again if none
// can deliver, as the volume may have moved.
func (c *volumeClient) open(ctx context.Context, r chunkRange) (io.ReadCloser, error) {
	volume, _, _ := strings.Cut(r.FileID, ",")
	c.mu.Lock()
	servers, cached := c.locations[volume]
	c.mu.Unlock()
	if cached {
		body, err := c.openAny(ctx, servers, r)
		if err == nil || ctx.Err() != nil {
			return body, err
		}
		fresh, lookupErr := c.lookup(ctx, volume)
		if lookupErr != nil || slices.Equal(fresh, servers) {
			return nil, err
		}
		return c.openAny(ctx, fresh, r)
	}
	servers, err := c.lookup(ctx, volume)
	if err != nil {
		return nil, err
	}
	return c.openAny(ctx, servers, r)
}

// lookup asks the master which servers have a volume.
func (c *volumeClient) lookup(ctx context.Context, volume string) ([]string, error) {
	resp, err := c.get(ctx, "http://"+c.master+"/dir/lookup?volumeId="+url.QueryEscape(volume), "")
	if err != nil {
		return nil, fmt.Errorf("%w: look up volume %s: %w", errServiceUnavailable, volume, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("look up volume %s: the master does not know it", volume)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: look up volume %s: status %d", errServiceUnavailable, volume, resp.StatusCode)
	}
	var result struct {
		Locations []struct {
			PublicURL string `json:"publicUrl"`
		} `json:"locations"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("look up volume %s: %w", volume, err)
	}
	var servers []string
	for _, location := range result.Locations {
		servers = append(servers, location.PublicURL)
	}
	if len(servers) == 0 {
		return nil, fmt.Errorf("%w: no server has volume %s", errServiceUnavailable, volume)
	}
	c.mu.Lock()
	c.locations[volume] = servers
	c.mu.Unlock()
	return servers, nil
}

// openAny returns the data from the first server that delivers it. If none
// does, the error is the one that is most worth a retry.
func (c *volumeClient) openAny(ctx context.Context, servers []string, r chunkRange) (io.ReadCloser, error) {
	var errs []error
	for _, server := range servers {
		body, err := c.openAt(ctx, server, r)
		if err == nil {
			return body, nil
		}
		errs = append(errs, fmt.Errorf("read %s from %s: %w", r.FileID, server, err))
		if ctx.Err() != nil {
			break
		}
	}
	return nil, joinErrors(errs)
}

// joinErrors joins errors under the S3 error that is most worth a retry.
func joinErrors(errs []error) error {
	err := errors.Join(errs...)
	for _, retryable := range []*s3Error{errSlowDown, errServiceUnavailable} {
		if errors.Is(err, retryable) {
			return fmt.Errorf("%w: %w", retryable, err)
		}
	}
	return err
}

func (c *volumeClient) openAt(ctx context.Context, server string, r chunkRange) (io.ReadCloser, error) {
	byteRange, status := "", http.StatusOK
	if r.length != r.Size {
		byteRange, status = fmt.Sprintf("bytes=%d-%d", r.offset, r.offset+r.length-1), http.StatusPartialContent
	}
	resp, err := c.get(ctx, "http://"+server+"/"+r.FileID, byteRange)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errServiceUnavailable, err)
	}
	switch {
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable:
		err = fmt.Errorf("%w: status %d", errSlowDown, resp.StatusCode)
	case resp.StatusCode >= 500:
		err = fmt.Errorf("%w: status %d", errServiceUnavailable, resp.StatusCode)
	case resp.StatusCode != status:
		err = fmt.Errorf("status %d, want %d", resp.StatusCode, status)
	case resp.ContentLength != r.length:
		err = fmt.Errorf("%d bytes, want %d", resp.ContentLength, r.length)
	default:
		body := bufio.NewReaderSize(resp.Body, 64<<10)
		if _, err = body.Peek(1); err == nil {
			return &bufferedBody{body, resp.Body}, nil
		}
		err = fmt.Errorf("%w: %w", errServiceUnavailable, err)
	}
	resp.Body.Close()
	return nil, err
}

func (c *volumeClient) get(ctx context.Context, url, byteRange string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	if byteRange != "" {
		req.Header.Set("Range", byteRange)
	}
	return c.http.Do(req)
}

type bufferedBody struct {
	io.Reader
	io.Closer
}

const (
	defaultChunkSize = 8 << 20
	parallelUploads  = 4 // for one object, each with a chunk in memory
	uploadAttempts   = 3
	uploadTimeout    = time.Minute // for one attempt
	parallelDiscards = 16
	discardTimeout   = 30 * time.Second // for all chunks of an upload
	removeTimeout    = 10 * time.Second // for one of them
)

// retryDelay is the wait before the second attempt. It doubles after that.
var retryDelay = 200 * time.Millisecond

// upload stores the next size bytes of data as chunks. If it fails, it returns
// the chunks that are stored nevertheless.
func (c *volumeClient) upload(ctx context.Context, data io.Reader, size int64) ([]Chunk, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	chunks := make([]Chunk, (size+c.chunkSize-1)/c.chunkSize)
	var readErr error
	slots := make(chan struct{}, parallelUploads)
	var wg sync.WaitGroup
	for i := range chunks {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
		n := min(size-int64(i)*c.chunkSize, c.chunkSize)
		buf, reuse := c.buffer(n)
		if _, readErr = io.ReadFull(data, buf); readErr != nil {
			if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
				readErr = errIncompleteBody
			}
			cancel(readErr)
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			fid, err := c.store(ctx, buf)
			if err != nil {
				cancel(err)
				return // the HTTP client may still be reading the buffer
			}
			chunks[i] = Chunk{FileID: fid, Size: n}
			reuse()
		})
	}
	wg.Wait()
	// If the client is gone, ctx is done as well, which says less.
	if err := cmp.Or(readErr, context.Cause(ctx)); err != nil {
		return slices.DeleteFunc(chunks, func(chunk Chunk) bool { return chunk.FileID == "" }), err
	}
	return chunks, nil
}

// buffer returns a buffer for n bytes, and a function to call when nothing uses
// it any more.
func (c *volumeClient) buffer(n int64) ([]byte, func()) {
	if n <= c.chunkSize/2 {
		return make([]byte, n), func() {} // small uploads must not take up a whole chunk
	}
	buf, ok := c.buffers.Get().(*[]byte)
	if !ok {
		buf = new(make([]byte, c.chunkSize))
	}
	return (*buf)[:n], func() { c.buffers.Put(buf) }
}

// store writes data to a new file on a volume server and returns the file ID.
// If that fails, it tries again with another file, which may be on another
// server.
func (c *volumeClient) store(ctx context.Context, data []byte) (string, error) {
	sum := crc32.Checksum(data, castagnoli)
	delay := retryDelay
	var errs []error
	for attempt := range uploadAttempts {
		if attempt > 0 {
			select {
			case <-time.After(delay):
				delay *= 2
			case <-ctx.Done():
				return "", joinErrors(errs)
			}
		}
		server, fid, err := c.assign(ctx)
		if err != nil {
			errs = append(errs, fmt.Errorf("assign a file: %w", err))
			continue
		}
		if err = c.put(ctx, server, fid, data, sum); err == nil {
			return fid, nil
		}
		errs = append(errs, fmt.Errorf("write %s to %s: %w", fid, server, err))
		if dial := new(net.OpError); errors.As(err, &dial) && dial.Op == "dial" {
			continue // nothing was sent
		}
		// The server may have stored the data all the same.
		if err := c.remove(context.WithoutCancel(ctx), server, fid); err != nil {
			errs = append(errs, err)
		}
	}
	return "", joinErrors(errs)
}

// assign asks the master for a new file ID and the server to write it to.
func (c *volumeClient) assign(ctx context.Context) (server, fid string, err error) {
	resp, err := c.get(ctx, "http://"+c.master+"/dir/assign", "")
	if err != nil {
		return "", "", fmt.Errorf("%w: %w", errServiceUnavailable, err)
	}
	defer resp.Body.Close()
	var result struct {
		FileID    string `json:"fid"`
		PublicURL string `json:"publicUrl"`
		Error     string `json:"error"`
	}
	err = json.NewDecoder(resp.Body).Decode(&result)
	if err != nil || resp.StatusCode != http.StatusOK || result.FileID == "" || result.PublicURL == "" {
		return "", "", fmt.Errorf("%w: status %d: %s", unavailable(resp.StatusCode), resp.StatusCode, result.Error)
	}
	return result.PublicURL, result.FileID, nil
}

// unavailable returns the S3 error for a server that did not accept a request.
func unavailable(status int) *s3Error {
	if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
		return errSlowDown
	}
	return errServiceUnavailable
}

// put writes a file. The server checks the CRC32C of the data, and writes it to
// disk before it answers. This goes on even if ctx is done: the server may
// complete a write that is cut off, and only after the file has been deleted.
func (c *volumeClient) put(ctx context.Context, server, fid string, data []byte, sum uint32) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), uploadTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, "http://"+server+"/"+fid+"?fsync=true", bytes.NewReader(data))
	if err != nil {
		return err
	}
	// Volume servers compress what looks like text, which RDMA could not read.
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("X-Seaweed-Content-Crc32c", base64.StdEncoding.EncodeToString([]byte{byte(sum >> 24), byte(sum >> 16), byte(sum >> 8), byte(sum)}))
	return c.send(req)
}

// remove deletes a file.
func (c *volumeClient) remove(ctx context.Context, server, fid string) error {
	ctx, cancel := context.WithTimeout(ctx, removeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, "http://"+server+"/"+fid, nil)
	if err == nil {
		err = c.send(req)
	}
	if err != nil {
		return fmt.Errorf("delete %s from %s: %w", fid, server, err)
	}
	return nil
}

func (c *volumeClient) send(req *http.Request) error {
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %w", errServiceUnavailable, err)
	}
	defer resp.Body.Close()
	message, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	if resp.StatusCode/100 != 2 && !(req.Method == http.MethodDelete && resp.StatusCode == http.StatusNotFound) {
		return fmt.Errorf("%w: status %d: %s", unavailable(resp.StatusCode), resp.StatusCode, message)
	}
	return nil
}

// discard deletes chunks that no object uses. It does so even if ctx is done.
func (c *volumeClient) discard(ctx context.Context, chunks []Chunk) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), discardTimeout)
	defer cancel()
	var mu sync.Mutex
	var firstErr error
	failed := 0
	slots := make(chan struct{}, parallelDiscards)
	var wg sync.WaitGroup
	for _, chunk := range chunks {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			if err := c.discardChunk(ctx, chunk); err != nil {
				mu.Lock()
				defer mu.Unlock()
				failed++
				firstErr = cmp.Or(firstErr, err)
			}
		})
	}
	wg.Wait()
	if failed > 1 {
		return fmt.Errorf("%w (and %d more)", firstErr, failed-1)
	}
	return firstErr
}

func (c *volumeClient) discardChunk(ctx context.Context, chunk Chunk) error {
	volume, _, _ := strings.Cut(chunk.FileID, ",")
	c.mu.Lock()
	servers := c.locations[volume]
	c.mu.Unlock()
	if servers == nil {
		var err error
		if servers, err = c.lookup(ctx, volume); err != nil {
			return fmt.Errorf("delete %s: %w", chunk.FileID, err)
		}
	}
	// The server deletes the other replicas too.
	return c.remove(ctx, servers[0], chunk.FileID)
}
