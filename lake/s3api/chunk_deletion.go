package s3api

import (
	"context"
	"time"
)

const (
	// garbageDelay lets requests finish that still read the data of an object
	// that has been replaced or deleted. S3 promises them all of it.
	garbageDelay     = time.Hour
	garbageBatchSize = 1000 // chunks

	// The wait after a failure doubles each time.
	minGarbageRetryDelay = 5 * time.Minute
	maxGarbageRetryDelay = 6 * time.Hour
)

var garbageInterval = time.Minute

// deleteGarbageRegularly deletes chunks that nothing refers to, and before that
// makes garbage of deleted tables, until ctx is cancelled.
func (s3a *S3ApiServer) deleteGarbageRegularly(ctx context.Context) {
	ticker := time.NewTicker(garbageInterval)
	defer ticker.Stop()
	for {
		if err := s3a.metadata.DiscardDeletedTables(ctx); err != nil && ctx.Err() == nil {
			s3a.log.Warn("the files of deleted tables could not be discarded yet", "error", err)
		}
		s3a.deleteGarbage(ctx, time.Now())
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

// deleteGarbage deletes the garbage that is due by now. Its record goes last, so
// whatever interrupts this, the chunks are tried again.
func (s3a *S3ApiServer) deleteGarbage(ctx context.Context, now time.Time) {
	deleted, left := 0, 0
	var firstErr error
	defer func() {
		switch {
		case ctx.Err() != nil:
		case firstErr != nil:
			s3a.log.Warn("unused data could not be deleted yet", "deleted", deleted, "left", left, "error", firstErr)
		case deleted > 0:
			s3a.log.Info("unused data deleted", "deleted", deleted)
		}
	}()
	last := ""
	for {
		batch, err := s3a.metadata.ListGarbage(ctx, now, last, garbageBatchSize)
		if err != nil {
			firstErr = err
			return
		}
		if len(batch) == 0 {
			return
		}
		last = batch[len(batch)-1].ID

		var chunks []Chunk
		for _, garbage := range batch {
			chunks = append(chunks, garbage.Chunks...)
		}
		failed, err := s3a.volumes.delete(ctx, chunks)
		if ctx.Err() != nil {
			return
		}
		if firstErr == nil {
			firstErr = err
		}
		deleted += len(chunks) - len(failed)
		left += len(failed)
		if err := s3a.metadata.UpdateGarbage(ctx, retryLater(batch, failed, now)); err != nil {
			firstErr = err
			return
		}
	}
}

// retryLater returns what to make of garbage once all its chunks but the failed
// ones are deleted.
func retryLater(batch []*Garbage, failed []Chunk, now time.Time) []*Garbage {
	left := make(map[string]bool, len(failed))
	for _, chunk := range failed {
		left[chunk.FileID] = true
	}
	updated := make([]*Garbage, len(batch))
	for i, garbage := range batch {
		update := &Garbage{ID: garbage.ID, Attempts: garbage.Attempts + 1}
		for _, chunk := range garbage.Chunks {
			if left[chunk.FileID] {
				update.Chunks = append(update.Chunks, chunk)
			}
		}
		update.Due = now.Add(garbageRetryDelay(update.Attempts)).UTC()
		updated[i] = update
	}
	return updated
}

func garbageRetryDelay(attempts int) time.Duration {
	delay := minGarbageRetryDelay
	for ; attempts > 1 && delay < maxGarbageRetryDelay; attempts-- {
		delay *= 2
	}
	return min(delay, maxGarbageRetryDelay)
}
