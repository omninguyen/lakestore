package s3api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDeleteGarbage(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	for _, data := range []string{randomData(3 * testChunkSize), "new"} {
		resp, body := g.put(t, "/bkt/new", data)
		checkPut(t, "put", resp, body, "")
	}
	start := time.Now()
	run := func(after time.Duration, want int) {
		t.Helper()
		g.s3a.deleteGarbage(t.Context(), start.Add(after))
		if volume.stored() != want {
			t.Errorf("%v later: %d files, want %d", after, volume.stored(), want)
		}
	}
	run(0, 4)
	run(garbageDelay-time.Minute, 4) // others may still read them

	// If one file cannot be deleted, only that one is tried again, and later.
	var stuck string
	for _, garbage := range g.store.garbage {
		stuck = garbage.Chunks[1].FileID
	}
	volume.refuse = func(fid string) bool { return fid == stuck }
	run(garbageDelay, 2)
	volume.refuse = nil
	run(garbageDelay+minGarbageRetryDelay-time.Second, 2)
	run(garbageDelay+minGarbageRetryDelay, 1)
	if len(g.store.garbage) != 0 {
		t.Errorf("garbage without files: %v", g.store.garbage)
	}
	if _, body := g.do(t, "GET", "/bkt/new"); body != "new" {
		t.Errorf("the object is now %q", body)
	}
	g.Close()
	for _, want := range []string{"could not be deleted yet\" deleted=2 left=1", "status 500", "msg=\"unused data deleted\" deleted=1"} {
		if !strings.Contains(g.log.String(), want) {
			t.Errorf("the log lacks %q: %s", want, g.log.String())
		}
	}
}

func TestDeleteMuchGarbage(t *testing.T) {
	g := newTestGateway(t)
	volume := g.seaweed.addVolume(t, "7", nil)
	volume.refuse = func(fid string) bool { return strings.HasSuffix(fid, "9") }
	chunk := func(i int) Chunk { return Chunk{"7," + strings.Repeat("a", i/10) + string(rune('0'+i%10)), 1} }
	const n = 2*garbageBatchSize + 500
	for i := range n {
		volume.files[chunk(i).FileID] = "x"
		if err := g.store.AddGarbage(t.Context(), NewGarbage([]Chunk{chunk(i)})); err != nil {
			t.Fatal(err)
		}
	}
	if left := g.filesLeft(t, volume); left != n/10 || len(g.store.garbage) != n/10 {
		t.Errorf("%d files and %d garbage are left, want %d", left, len(g.store.garbage), n/10)
	}
}

func TestRetryLater(t *testing.T) {
	now := testModified
	a, b, c := Chunk{"1,a", 1}, Chunk{"1,b", 1}, Chunk{"1,c", 1}
	got := retryLater([]*Garbage{
		{ID: "1", Chunks: []Chunk{a, b}},
		{ID: "2", Chunks: []Chunk{c}, Attempts: 2},
		{ID: "3"},
	}, []Chunk{c, b}, now)
	want := []*Garbage{
		{ID: "1", Chunks: []Chunk{b}, Attempts: 1, Due: now.Add(5 * time.Minute)},
		{ID: "2", Chunks: []Chunk{c}, Attempts: 3, Due: now.Add(20 * time.Minute)},
		{ID: "3", Attempts: 1, Due: now.Add(5 * time.Minute)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	for attempts, want := range map[int]time.Duration{1: 5 * time.Minute, 2: 10 * time.Minute, 7: 320 * time.Minute, 8: 6 * time.Hour, 1 << 40: 6 * time.Hour} {
		if got := garbageRetryDelay(attempts); got != want {
			t.Errorf("%v after %d attempts, want %v", got, attempts, want)
		}
	}
}

// garbageHook changes what happens when garbage is listed or updated.
type garbageHook struct {
	MetadataStore
	list, update func() error
}

func (s garbageHook) ListGarbage(ctx context.Context, due time.Time, after string, limit int) ([]*Garbage, error) {
	if err := s.list(); err != nil {
		return nil, err
	}
	return s.MetadataStore.ListGarbage(ctx, due, after, limit)
}

func (s garbageHook) UpdateGarbage(ctx context.Context, garbage []*Garbage) error {
	if err := s.update(); err != nil {
		return err
	}
	return s.MetadataStore.UpdateGarbage(ctx, garbage)
}

// Whatever goes wrong, the record must stay until the files are gone.
func TestDeleteGarbageInterrupted(t *testing.T) {
	ok, broken := func() error { return nil }, func() error { return errors.New("connection lost") }
	for name, tt := range map[string]struct {
		list, update func() error
		cancel       bool
		log          string
	}{
		"list":     {broken, ok, false, "connection lost"},
		"update":   {ok, broken, false, "connection lost"},
		"shutdown": {ok, func() error { t.Error("updated after the shutdown"); return nil }, true, ""},
	} {
		g := newTestGateway(t)
		volume := g.seaweed.addVolume(t, "7", nil)
		volume.files["7,a"] = "data"
		if err := g.store.AddGarbage(t.Context(), NewGarbage([]Chunk{{"7,a", 4}})); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		volume.refuse = func(string) bool {
			if tt.cancel {
				cancel()
			}
			return tt.cancel
		}
		g.s3a.metadata = garbageHook{g.store, tt.list, tt.update}
		g.s3a.deleteGarbage(ctx, time.Now().Add(garbageDelay))
		if len(g.store.garbage) != 1 {
			t.Errorf("%s: the garbage is forgotten", name)
		}
		volume.refuse = nil
		g.s3a.metadata = g.store
		if left := g.filesLeft(t, volume); left != 0 || len(g.store.garbage) != 0 {
			t.Errorf("%s: %d files and %v are left", name, left, g.store.garbage)
		}
		g.Close()
		if log := g.log.String(); !strings.Contains(log, tt.log) || tt.log == "" && strings.Contains(log, "level=WARN") {
			t.Errorf("%s: log %s", name, log)
		}
	}
}

// closableStore reports what is done to it after it has been closed.
type closableStore struct {
	MetadataStore
	t      *testing.T
	closed atomic.Bool
	failed atomic.Bool // DiscardDeletedTables
}

func (s *closableStore) ListGarbage(ctx context.Context, due time.Time, after string, limit int) ([]*Garbage, error) {
	defer func() {
		if s.closed.Load() {
			s.t.Error("the store was closed while garbage was deleted")
		}
	}()
	time.Sleep(2 * time.Millisecond) // so that this is what goes on most of the time
	return s.MetadataStore.ListGarbage(ctx, due, after, limit)
}

// DiscardDeletedTables fails the first time.
func (s *closableStore) DiscardDeletedTables(ctx context.Context) error {
	if !s.failed.Swap(true) {
		return errors.New("disk full")
	}
	return s.MetadataStore.DiscardDeletedTables(ctx)
}

func (s *closableStore) Close() error {
	s.closed.Store(true)
	return nil
}

func TestRunDeletesGarbage(t *testing.T) {
	setForTest(t, &garbageInterval, time.Millisecond)
	f := newFakeSeaweed(t)
	volume := f.addVolume(t, "7", nil)
	store := &closableStore{MetadataStore: newMemoryStore(), t: t}
	RegisterMetadataStore("closable", func(json.RawMessage) (MetadataStore, error) { return store, nil })
	defer delete(metadataStores, "closable")

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error)
	go func() {
		done <- Run(ctx, newTestLog(t), Options{Addr: "127.0.0.1:0", MetadataPath: metadataConfig(t, `{"store": "closable"}`), Master: f.master})
	}()
	for i := range 3 { // it must go on
		fid := fmt.Sprintf("7,%d", i)
		volume.mu.Lock()
		volume.files[fid] = "data"
		volume.mu.Unlock()
		if err := store.AddGarbage(ctx, &Garbage{Due: time.Now(), Chunks: []Chunk{{fid, 4}}}); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(5 * time.Second); volume.stored() != 0; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the file is not deleted")
			}
		}
	}

	// The files of a table become garbage once the table is deleted.
	for _, err := range []error{
		store.CreateTableBucket(ctx, &TableBucketMetadata{Name: "lake"}),
		store.CreateNamespace(ctx, "lake", &NamespaceMetadata{Name: "sales"}),
		store.CreateTable(ctx, "lake", &TableMetadata{Namespace: "sales", Name: "orders", Bucket: "a--table-s3"}),
		store.PutObject(ctx, "a--table-s3", "k", &ObjectMetadata{Chunks: []Chunk{{"7,9", 4}}}, nil),
		store.DeleteTable(ctx, "lake", "sales", "orders", nil),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		list, err := store.MetadataStore.ListGarbage(ctx, time.Now().Add(garbageDelay), "", 1)
		if err != nil || time.Now().After(deadline) {
			t.Fatalf("the file of a deleted table is not garbage, %v", err)
		}
		if len(list) == 1 && list[0].Chunks[0].FileID == "7,9" {
			break
		}
	}

	cancel()
	if err := <-done; err != nil || !store.closed.Load() {
		t.Errorf("Run: %v, closed the store: %v", err, store.closed.Load())
	}
}
