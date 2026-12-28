package s3api

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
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
		if _, ok := v.files[fid]; !ok {
			w.WriteHeader(http.StatusNotFound)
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

func TestDiscard(t *testing.T) {
	f := newFakeSeaweed(t)
	volume := f.addVolume(t, "7", nil)
	c := newTestVolumeClient(f.master)
	chunks, err := c.upload(t.Context(), strings.NewReader(randomData(40*testChunkSize)), 40*testChunkSize)
	if err != nil || volume.stored() != 40 {
		t.Fatalf("upload: %v, %d files", err, volume.stored())
	}
	// Those that cannot be deleted must not keep the others from it.
	f.move("8", closedServer())
	lost := []Chunk{{"8,a", 1}, {"9,a", 1}, {"8,b", 1}}
	if err := c.discard(t.Context(), slices.Concat(lost, chunks)); err == nil || !strings.Contains(err.Error(), "and 2 more") || volume.stored() != 0 {
		t.Errorf("discard: %v, %d files are left", err, volume.stored())
	}
	if err := c.discard(t.Context(), lost[:1]); err == nil || !strings.Contains(err.Error(), "8,a") {
		t.Errorf("discard of one chunk: %v", err)
	}
	if err := c.discard(t.Context(), chunks); err != nil {
		t.Errorf("discard of what is gone already: %v", err)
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
