package s3api

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// volumeClient reads chunks from SeaweedFS volume servers over HTTP.
type volumeClient struct {
	master string // host:port
	http   *http.Client

	mu        sync.Mutex
	locations map[string][]string // host:port of the servers with a volume, by volume ID
}

func newVolumeClient(master string) *volumeClient {
	return &volumeClient{
		master: master,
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
	err := errors.Join(errs...)
	for _, retryable := range []*s3Error{errSlowDown, errServiceUnavailable} {
		if errors.Is(err, retryable) {
			return nil, fmt.Errorf("%w: %w", retryable, err)
		}
	}
	return nil, err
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
