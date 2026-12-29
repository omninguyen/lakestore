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

// reader returns a reader for parts of chunks. It holds one at a time in memory:
// unlike the body that open returns, it can try again when the data stops
// coming.
func (c *volumeClient) reader(ctx context.Context, ranges []chunkRange) io.Reader {
	return &chunkReader{ctx: ctx, volumes: c, ranges: ranges, reuse: func() {}}
}

type chunkReader struct {
	ctx     context.Context
	volumes *volumeClient
	ranges  []chunkRange // that are still to be loaded
	data    []byte       // the rest of the one before
	reuse   func()       // gives back the buffer of data
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		r.reuse()
		r.reuse = func() {}
		if len(r.ranges) == 0 {
			return 0, io.EOF
		}
		buf, reuse := r.volumes.buffer(r.ranges[0].length)
		if err := r.volumes.load(r.ctx, r.ranges[0], buf); err != nil {
			return 0, err
		}
		r.data, r.reuse, r.ranges = buf, reuse, r.ranges[1:]
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

// load reads part of a chunk into buf, which has its length.
func (c *volumeClient) load(ctx context.Context, r chunkRange, buf []byte) error {
	return retry(ctx, func() error {
		ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
		defer cancel()
		body, err := c.open(ctx, r)
		if err != nil {
			return err
		}
		defer body.Close()
		if _, err := io.ReadFull(body, buf); err != nil {
			return fmt.Errorf("%w: read %s: %w", errServiceUnavailable, r.FileID, err)
		}
		return nil
	})
}

const (
	defaultChunkSize = 8 << 20
	parallelUploads  = 4 // for one object, each with a chunk in memory
	maxAttempts      = 3 // to store or load a chunk
	parallelDeletes  = 16
)

var (
	attemptTimeout = time.Minute
	retryDelay     = 200 * time.Millisecond // before the second attempt; it doubles after that
)

// retry calls attempt until it succeeds, or has failed too often.
func retry(ctx context.Context, attempt func() error) error {
	delay := retryDelay
	var errs []error
	for {
		err := attempt()
		if err == nil {
			return nil
		}
		if errs = append(errs, err); len(errs) == maxAttempts {
			return joinErrors(errs)
		}
		select {
		case <-time.After(delay):
			delay *= 2
		case <-ctx.Done():
			return joinErrors(errs)
		}
	}
}

var deleteTimeout = 10 * time.Second // for one file

// upload stores the next size bytes of data as chunks. If it fails, it returns
// those that are stored nevertheless. Files that may have been stored but are
// not used are returned as unused, also if it succeeds.
func (c *volumeClient) upload(ctx context.Context, data io.Reader, size int64) (chunks, unused []Chunk, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	chunks = make([]Chunk, (size+c.chunkSize-1)/c.chunkSize)
	var mu sync.Mutex // for unused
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
			fid, failed, err := c.store(ctx, buf)
			if len(failed) > 0 {
				mu.Lock()
				defer mu.Unlock()
				for _, fid := range failed {
					unused = append(unused, Chunk{FileID: fid, Size: n})
				}
			}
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
		return slices.DeleteFunc(chunks, func(chunk Chunk) bool { return chunk.FileID == "" }), unused, err
	}
	return chunks, unused, nil
}

// buffer returns a buffer for n bytes, and a function to call when nothing uses
// it any more.
func (c *volumeClient) buffer(n int64) ([]byte, func()) {
	if n <= c.chunkSize/2 || n > c.chunkSize {
		return make([]byte, n), func() {} // little data must not take up a whole chunk
	}
	buf, ok := c.buffers.Get().(*[]byte)
	if !ok {
		buf = new(make([]byte, c.chunkSize))
	}
	return (*buf)[:n], func() { c.buffers.Put(buf) }
}

// store writes data to a new file on a volume server and returns the file ID.
// If that fails, it tries again with another file, which may be on another
// server. It returns the files that failed but may be there all the same.
func (c *volumeClient) store(ctx context.Context, data []byte) (fid string, failed []string, err error) {
	sum := crc32.Checksum(data, castagnoli)
	err = retry(ctx, func() error {
		server, assigned, err := c.assign(ctx)
		if err != nil {
			return fmt.Errorf("assign a file: %w", err)
		}
		if err = c.put(ctx, server, assigned, data, sum); err == nil {
			fid = assigned
			return nil
		}
		if dial := new(net.OpError); !errors.As(err, &dial) || dial.Op != "dial" { // the server got something
			failed = append(failed, assigned)
		}
		return fmt.Errorf("write %s to %s: %w", assigned, server, err)
	})
	return fid, failed, err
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
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), attemptTimeout)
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

// delete deletes chunks. It returns those that it could not delete, and the
// first reason.
func (c *volumeClient) delete(ctx context.Context, chunks []Chunk) (failed []Chunk, err error) {
	// The known locations may be old, and a server answers the same for a volume
	// it does not have as for a file that is gone.
	lookups := make(map[string]func() ([]string, error))
	var mu sync.Mutex
	down := make(map[string]error) // so that not every chunk has to time out
	try := func(server string, request func() error) error {
		mu.Lock()
		err := down[server]
		mu.Unlock()
		if err != nil {
			return err
		}
		err = request()
		if noAnswer := new(url.Error); errors.As(err, &noAnswer) {
			mu.Lock()
			defer mu.Unlock()
			down[server] = err
		}
		return err
	}
	slots := make(chan struct{}, parallelDeletes)
	var wg sync.WaitGroup
	for _, chunk := range chunks {
		volume, _, _ := strings.Cut(chunk.FileID, ",")
		lookup := lookups[volume]
		if lookup == nil {
			lookup = sync.OnceValues(func() (servers []string, err error) {
				err = try(c.master, func() error {
					servers, err = c.lookup(ctx, volume)
					return err
				})
				return servers, err
			})
			lookups[volume] = lookup
		}
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			servers, chunkErr := lookup()
			if chunkErr == nil {
				chunkErr = try(servers[0], func() error { return c.deleteFile(ctx, servers[0], chunk.FileID) })
			}
			if chunkErr != nil {
				mu.Lock()
				defer mu.Unlock()
				failed = append(failed, chunk)
				err = cmp.Or(err, chunkErr)
			}
		})
	}
	wg.Wait()
	return failed, err
}

// deleteFile deletes a file and its replicas on other servers.
func (c *volumeClient) deleteFile(ctx context.Context, server, fid string) error {
	ctx, cancel := context.WithTimeout(ctx, deleteTimeout)
	defer cancel()
	// Without fsync, the file could come back after a crash.
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, "http://"+server+"/"+fid+"?fsync=true", nil)
	if err == nil {
		err = c.send(req)
	}
	if err != nil {
		return fmt.Errorf("delete %s from %s: %w", fid, server, err)
	}
	return nil
}
