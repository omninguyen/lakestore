package leveldb

import (
	"fmt"
	"sync/atomic"

	"github.com/syndtr/goleveldb/leveldb/storage"
)

// journalGuard stops all writes to LevelDB's journal once one could not be
// synced to disk, until the store is opened again.
//
// Without it, LevelDB gives the next write the same sequence number as the
// failed one. That write succeeds, but is dropped when the journal is replayed.
type journalGuard struct {
	storage.Storage
	failed atomic.Pointer[error]
}

func (g *journalGuard) Create(fd storage.FileDesc) (storage.Writer, error) {
	if fd.Type != storage.TypeJournal {
		return g.Storage.Create(fd)
	}
	if err := g.err(); err != nil {
		return nil, err
	}
	w, err := g.Storage.Create(fd)
	if err != nil {
		return nil, err
	}
	return &guardedJournal{Writer: w, guard: g}, nil
}

func (g *journalGuard) err() error {
	if err := g.failed.Load(); err != nil {
		return fmt.Errorf("writes are stopped since an earlier one failed: %w", *err)
	}
	return nil
}

type guardedJournal struct {
	storage.Writer
	guard *journalGuard
}

func (w *guardedJournal) Write(p []byte) (int, error) {
	if err := w.guard.err(); err != nil {
		return 0, err
	}
	return w.Writer.Write(p)
}

func (w *guardedJournal) Sync() error {
	err := w.Writer.Sync()
	if err != nil {
		w.guard.failed.CompareAndSwap(nil, &err)
	}
	return err
}
