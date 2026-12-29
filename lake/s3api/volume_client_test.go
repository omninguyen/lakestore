package s3api

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeSeaweed is a SeaweedFS master that knows some volume servers.
type fakeSeaweed struct {
	master string // host:port

	mu        sync.Mutex
	locations map[string][]string // by volume
	lookups   int
	assigns   int
	writable  []string // volumes that new files go to, in turn
}

func newFakeSeaweed(t *testing.T) *fakeSeaweed {
	f := &fakeSeaweed{locations: map[string][]string{}}
	f.master = serveHTTP(t, func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if r.URL.Path == "/dir/assign" {
			if len(f.writable) == 0 {
				w.WriteHeader(http.StatusNotAcceptable)
				io.WriteString(w, `{"error": "No writable volumes"}`)
				return
			}
			volume := f.writable[f.assigns%len(f.writable)]
			f.assigns++
			json.NewEncoder(w).Encode(map[string]any{"fid": fmt.Sprintf("%s,%d", volume, f.assigns), "url": "volume.internal:8080", "publicUrl": f.locations[volume][0]})
			return
		}
		f.lookups++
		servers, ok := f.locations[r.FormValue("volumeId")]
		if r.URL.Path != "/dir/lookup" || !ok {
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `{"error": "volume id not found"}`)
			return
		}
		type location map[string]string
		locations := []location{}
		for _, server := range servers {
			locations = append(locations, location{"url": "volume.internal:8080", "publicUrl": server})
		}
		json.NewEncoder(w).Encode(map[string]any{"locations": locations})
	})
	return f
}

// move says which servers have a volume from now on.
func (f *fakeSeaweed) move(volume string, servers ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.locations[volume] = servers
}

// addServer starts a volume server with the given files.
func (f *fakeSeaweed) addServer(t *testing.T, files map[string]string) string {
	return serveHTTP(t, func(w http.ResponseWriter, r *http.Request) {
		data, ok := files[r.URL.Path[1:]]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		http.ServeContent(w, r, "", time.Time{}, strings.NewReader(data))
	})
}

const testChunkSize = 64 << 10

func newTestVolumeClient(master string) *volumeClient {
	c := newVolumeClient(master)
	c.chunkSize = testChunkSize
	return c
}

// fakeVolume is a volume server that files can be written to.
type fakeVolume struct {
	addr string
	// fail returns a status other than 0 to answer an upload with.
	fail func(upload int) int
	// delay is the time between the arrival of data and its storage.
	delay time.Duration
	// refuse returns whether a file cannot be deleted.
	refuse func(fid string) bool

	mu       sync.Mutex
	files    map[string]string
	uploads  int
	parallel int // uploads at the moment
	most     int // most uploads at the same time
}

// addVolume starts a volume server that is the only one with the volume, and
// has new files written to it.
func (f *fakeSeaweed) addVolume(t *testing.T, volume string, fail func(upload int) int) *fakeVolume {
	v := &fakeVolume{files: map[string]string{}, fail: fail, delay: 2 * time.Millisecond}
	v.addr = serveHTTP(t, v.serve)
	f.move(volume, v.addr)
	f.writable = append(f.writable, volume)
	return v
}

func (v *fakeVolume) serve(w http.ResponseWriter, r *http.Request) {
	fid := r.URL.Path[1:]
	v.mu.Lock()
	defer v.mu.Unlock()
	switch r.Method {
	case http.MethodGet:
		data, ok := v.files[fid]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		http.ServeContent(w, r, "", time.Time{}, strings.NewReader(data))
	case http.MethodDelete:
		if v.refuse != nil && v.refuse(fid) {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if _, ok := v.files[fid]; !ok || r.FormValue("fsync") != "true" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		delete(v.files, fid)
	case http.MethodPut:
		upload := v.uploads
		v.uploads++
		v.parallel++
		v.most = max(v.most, v.parallel)
		v.mu.Unlock()
		data, err := io.ReadAll(r.Body)
		time.Sleep(v.delay)
		v.mu.Lock()
		v.parallel--
		sum := crc32.Checksum(data, castagnoli)
		if err != nil || r.Header.Get("Content-Type") != "application/octet-stream" || r.FormValue("fsync") != "true" ||
			r.Header.Get("X-Seaweed-Content-Crc32c") != base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, sum)) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		v.files[fid] = string(data) // even if it reports a failure
		status := http.StatusCreated
		if v.fail != nil {
			if s := v.fail(upload); s != 0 {
				status = s
			}
		}
		w.WriteHeader(status)
	}
}

// stored returns the number of files.
func (v *fakeVolume) stored() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.files)
}

func serveHTTP(t *testing.T, h http.HandlerFunc) string {
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String()
}

// closedServer returns an address that refuses connections.
func closedServer() string {
	srv := httptest.NewServer(nil)
	srv.Close()
	return srv.Listener.Addr().String()
}

func answer(status int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) }
}

func TestChunkRanges(t *testing.T) {
	a, b, c := Chunk{"1,a", 8}, Chunk{"2,b", 8}, Chunk{"3,c", 4}
	for _, tt := range []struct {
		offset, length int64
		want           []chunkRange
	}{
		{0, 20, []chunkRange{{a, 0, 8}, {b, 0, 8}, {c, 0, 4}}},
		{0, 8, []chunkRange{{a, 0, 8}}},
		{8, 1, []chunkRange{{b, 0, 1}}},
		{7, 2, []chunkRange{{a, 7, 1}, {b, 0, 1}}},
		{19, 1, []chunkRange{{c, 3, 1}}},
		{0, 0, nil},
	} {
		if got := chunkRanges([]Chunk{a, b, c}, tt.offset, tt.length); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%d+%d: %v, want %v", tt.offset, tt.length, got, tt.want)
		}
	}
}

func TestReadFromReplica(t *testing.T) {
	good := map[string]string{"1,a": testData[:8]}
	for name, first := range map[string]func(t *testing.T, f *fakeSeaweed) string{
		"refused":    func(*testing.T, *fakeSeaweed) string { return closedServer() },
		"overloaded": func(t *testing.T, _ *fakeSeaweed) string { return serveHTTP(t, answer(503)) },
		"missing":    func(t *testing.T, f *fakeSeaweed) string { return f.addServer(t, nil) },
		"wrong size": func(t *testing.T, f *fakeSeaweed) string { return f.addServer(t, map[string]string{"1,a": "short"}) },
		"no data": func(t *testing.T, _ *fakeSeaweed) string {
			return serveHTTP(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", "8")
				w.WriteHeader(http.StatusOK)
				http.NewResponseController(w).Flush()
				panic(http.ErrAbortHandler)
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := newTestGateway(t)
			g.seaweed.move("1", first(t, g.seaweed), g.seaweed.addServer(t, good))
			if resp, body := g.do(t, "GET", "/bkt/key"); resp.StatusCode != 200 || body != testData {
				t.Errorf("status %d, body %q", resp.StatusCode, body)
			}
		})
	}
}

func TestReadFromMovedVolume(t *testing.T) {
	g := newTestGateway(t)
	old := g.seaweed.addServer(t, map[string]string{"1,a": testData[:8]})
	g.seaweed.move("1", old)
	for range 3 {
		if _, body := g.do(t, "GET", "/bkt/key"); body != testData {
			t.Fatalf("body %q", body)
		}
	}
	if g.seaweed.lookups != 3 {
		t.Errorf("%d lookups for 3 volumes", g.seaweed.lookups)
	}

	c := newVolumeClient(g.seaweed.master)
	c.locations["1"] = []string{closedServer()}
	body, err := c.open(t.Context(), chunkRange{Chunk{"1,a", 8}, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	if data, err := io.ReadAll(body); string(data) != "234" || err != nil {
		t.Errorf("%q, %v", data, err)
	}
	if got := c.locations["1"]; !reflect.DeepEqual(got, []string{old}) {
		t.Errorf("cached locations: %v", got)
	}
}

// A copy must not fail because a server is gone for a moment.
func TestChunkReader(t *testing.T) {
	setForTest(t, &attemptTimeout, 100*time.Millisecond)
	setForTest(t, &retryDelay, time.Millisecond)
	data := randomData(3*testChunkSize + 7)
	chunks := []Chunk{{"7,a", testChunkSize}, {"7,b", 2 * testChunkSize}, {"7,c", 7}}
	for _, tt := range []struct {
		name string
		fail func(w http.ResponseWriter, r *http.Request)
		want error // if it fails every time
	}{
		{"busy", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }, errSlowDown},
		{"cut off", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", fmt.Sprint(2*testChunkSize-1))
			w.WriteHeader(http.StatusPartialContent)
			w.Write(make([]byte, testChunkSize))
			panic(http.ErrAbortHandler)
		}, errServiceUnavailable},
		{"hanging", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", fmt.Sprint(2*testChunkSize-1))
			w.WriteHeader(http.StatusPartialContent)
			w.Write(make([]byte, testChunkSize))
			http.NewResponseController(w).Flush()
			<-r.Context().Done()
		}, errServiceUnavailable},
	} {
		for _, failures := range []int32{0, maxAttempts - 1, maxAttempts} {
			f := newFakeSeaweed(t)
			var requests atomic.Int32 // for the second chunk
			f.move("7", serveHTTP(t, func(w http.ResponseWriter, r *http.Request) {
				file := data[testChunkSize : 3*testChunkSize]
				switch r.URL.Path {
				case "/7,a":
					file = data[:testChunkSize]
				case "/7,c":
					file = data[3*testChunkSize:]
				default:
					if requests.Add(1) <= failures {
						tt.fail(w, r)
						return
					}
				}
				http.ServeContent(w, r, "", time.Time{}, strings.NewReader(file))
			}))
			c := newTestVolumeClient(f.master)
			// All but the first byte of the second chunk, and part of the others.
			ranges := []chunkRange{{chunks[0], 5, testChunkSize - 5}, {chunks[1], 1, 2*testChunkSize - 1}, {chunks[2], 0, 6}}
			want := data[5:testChunkSize] + data[testChunkSize+1:3*testChunkSize+6]
			reader := c.reader(t.Context(), ranges)
			got, err := io.ReadAll(reader)
			if failures < maxAttempts {
				if err != nil || string(got) != want {
					t.Errorf("%s %d times: %d bytes, %v", tt.name, failures, len(got), err)
				}
				continue
			}
			if !errors.Is(err, tt.want) || string(got) != want[:testChunkSize-5] {
				t.Errorf("%s: %d bytes, %v", tt.name, len(got), err)
			}
			if got, err := io.ReadAll(reader); err != nil || string(got) != want[testChunkSize-5:] {
				t.Errorf("%s: %d bytes after the failure, %v", tt.name, len(got), err)
			}
		}
	}

	f := newFakeSeaweed(t)
	f.move("7", serveHTTP(t, answer(503)))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if n, err := newTestVolumeClient(f.master).reader(ctx, []chunkRange{{chunks[2], 0, 7}}).Read(make([]byte, 9)); n != 0 || err == nil {
		t.Errorf("read %d bytes after the request was canceled, %v", n, err)
	}
}

func TestDeleteChunks(t *testing.T) {
	f := newFakeSeaweed(t)
	volume := f.addVolume(t, "7", nil)
	c := newTestVolumeClient(f.master)
	chunks, unused, err := c.upload(t.Context(), strings.NewReader(randomData(40*testChunkSize)), 40*testChunkSize)
	if err != nil || len(unused) != 0 || volume.stored() != 40 {
		t.Fatalf("upload: %v, %d files and %d unused", err, volume.stored(), len(unused))
	}
	// Those that cannot be deleted must not keep the others from it.
	volume.refuse = func(fid string) bool { return fid == chunks[1].FileID }
	f.move("8", closedServer())
	lost := []Chunk{{"8,a", 1}, {"9,a", 1}, {"8,b", 1}}
	failed, err := c.delete(t.Context(), slices.Concat(lost, chunks))
	if want := append(slices.Clone(lost), chunks[1]); !sameChunks(failed, want) || err == nil || volume.stored() != 1 {
		t.Errorf("failed to delete %v, %v; %d files are left", failed, err, volume.stored())
	}
	volume.refuse = nil
	if failed, err := c.delete(t.Context(), chunks); len(failed) != 0 || err != nil || volume.stored() != 0 {
		t.Errorf("failed to delete what is mostly gone already: %v, %v", failed, err)
	}
	if failed, err := c.delete(t.Context(), nil); len(failed) != 0 || err != nil {
		t.Errorf("failed to delete nothing: %v, %v", failed, err)
	}
}

func sameChunks(a, b []Chunk) bool {
	order := func(a, b Chunk) int { return strings.Compare(a.FileID, b.FileID) }
	return slices.Equal(slices.SortedFunc(slices.Values(a), order), slices.SortedFunc(slices.Values(b), order))
}

// To a server that does not have the volume any more, all files are gone.
func TestDeleteFromMovedVolume(t *testing.T) {
	f := newFakeSeaweed(t)
	old, volume := f.addVolume(t, "7", nil), f.addVolume(t, "7", nil)
	volume.files["7,a"] = "data"
	c := newTestVolumeClient(f.master)
	c.locations["7"] = []string{old.addr}
	if failed, err := c.delete(t.Context(), []Chunk{{"7,a", 4}}); len(failed) != 0 || err != nil || volume.stored() != 0 {
		t.Errorf("failed to delete %v, %v; %d files are left", failed, err, volume.stored())
	}
}

// A server that does not answer must not hold up the files on others.
func TestDeleteTimeout(t *testing.T) {
	setForTest(t, &deleteTimeout, 100*time.Millisecond)
	f := newFakeSeaweed(t)
	var requests atomic.Int32
	f.move("6", serveHTTP(t, func(_ http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		<-r.Context().Done()
	}))
	volume := f.addVolume(t, "7", nil)
	var chunks []Chunk
	for i := range 200 {
		chunks = append(chunks, Chunk{fmt.Sprintf("6,%d", i), 1})
	}
	volume.files["7,a"] = "data"
	start := time.Now()
	failed, err := newTestVolumeClient(f.master).delete(t.Context(), append(chunks, Chunk{"7,a", 4}))
	if !sameChunks(failed, chunks) || !errors.Is(err, context.DeadlineExceeded) || volume.stored() != 0 {
		t.Errorf("%d chunks failed, %v; %d files are left", len(failed), err, volume.stored())
	}
	if n := requests.Load(); n > parallelDeletes || time.Since(start) > 5*time.Second {
		t.Errorf("%d requests in %v", n, time.Since(start))
	}
}

func TestReadFailures(t *testing.T) {
	for name, tt := range map[string]struct {
		damage func(t *testing.T, g *testGateway)
		want   *s3Error
		logged string
	}{
		"refused": {func(t *testing.T, g *testGateway) { g.seaweed.move("1", closedServer()) }, errServiceUnavailable, "refused"},
		"failing": {func(t *testing.T, g *testGateway) { g.seaweed.move("1", serveHTTP(t, answer(500))) }, errServiceUnavailable, "status 500"},
		"busy":    {func(t *testing.T, g *testGateway) { g.seaweed.move("1", serveHTTP(t, answer(429))) }, errSlowDown, "status 429"},
		"busy and refused": {func(t *testing.T, g *testGateway) {
			g.seaweed.move("1", closedServer(), serveHTTP(t, answer(503)))
		}, errSlowDown, "refused"},
		"lost and refused": {func(t *testing.T, g *testGateway) {
			g.seaweed.move("1", g.seaweed.addServer(t, nil), closedServer())
		}, errServiceUnavailable, "status 404"},
		"no server": {func(t *testing.T, g *testGateway) { g.seaweed.move("1") }, errServiceUnavailable, "no server"},
		"lost":      {func(t *testing.T, g *testGateway) { g.seaweed.move("1", g.seaweed.addServer(t, nil)) }, errInternalError, "status 404"},
		"unknown volume": {func(t *testing.T, g *testGateway) {
			if err := g.store.PutObject(t.Context(), "bkt", "key", &ObjectMetadata{Size: 1, Chunks: []Chunk{{"9,z", 1}}}, nil); err != nil {
				t.Fatal(err)
			}
		}, errInternalError, "does not know"},
	} {
		t.Run(name, func(t *testing.T) {
			g := newTestGateway(t)
			tt.damage(t, g)
			resp, body := g.do(t, "GET", "/bkt/key")
			if resp.StatusCode != tt.want.Status || !strings.Contains(body, "<Code>"+tt.want.Code+"</Code>") {
				t.Errorf("status %d, %s; want %s", resp.StatusCode, body, tt.want.Code)
			}
			if strings.Contains(body, "127.0.0.1") {
				t.Errorf("the client is told about the volume servers: %s", body)
			}
			g.Close()
			if !strings.Contains(g.log.String(), tt.logged) {
				t.Errorf("log lacks %q: %s", tt.logged, g.log.String())
			}
		})
	}
}

// Losing a later chunk must break the download, not shorten the object.
func TestReadFailsHalfway(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.move("2", closedServer())
	resp, err := http.Get(g.URL + "/bkt/key")
	if err != nil {
		return // the connection was dropped before any data was sent
	}
	defer resp.Body.Close()
	if body, err := io.ReadAll(resp.Body); err == nil || !strings.HasPrefix(testData, string(body)) {
		t.Errorf("body %q, %v", body, err)
	}
}

// HEAD needs the metadata only.
func TestHeadDoesNotReadData(t *testing.T) {
	g := newTestGateway(t)
	g.seaweed.move("1", closedServer())
	if resp, _ := g.do(t, "HEAD", "/bkt/key"); resp.StatusCode != 200 || resp.ContentLength != 20 {
		t.Errorf("status %d, length %d", resp.StatusCode, resp.ContentLength)
	}
	if g.seaweed.lookups != 0 {
		t.Errorf("%d lookups", g.seaweed.lookups)
	}
}

func TestRetryStopsWithRequest(t *testing.T) {
	setForTest(t, &retryDelay, time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	attempts := 0
	err := retry(ctx, func() error {
		attempts++
		cancel()
		return errServiceUnavailable
	})
	if attempts != 1 || !errors.Is(err, errServiceUnavailable) {
		t.Errorf("%d attempts, %v", attempts, err)
	}
}
