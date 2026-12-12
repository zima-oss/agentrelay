// Package file is the event store for local runs: one append-only JSON
// Lines file. See Store.
package file

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/zima-oss/agentrelay/internal/eventstore"
	"github.com/zima-oss/agentrelay/internal/eventstore/memory"
)

// Store is an eventstore.Store backed by one append-only JSON Lines file:
// one Record per line, all streams interleaved. On Open it reads the whole
// file into a memory.Index; reads are served from memory, writes go to disk
// first.
//
// It is meant for local runs and demos: one process, one file. It survives
// a restart (that is its whole point) and a crash in the middle of a write.
type Store struct {
	// mu guards everything below. One lock over both the disk write and the
	// index update makes them one step: readers never see an event that is
	// not on disk.
	mu      sync.RWMutex
	idx     *memory.Index // the in-memory copy of the file
	closed  bool
	logFile *os.File
	sync    bool
	size    int64 // bytes of complete lines on disk
	// broken is set when a failed write could not be rolled back.
	broken error
}

// Options tune Store.
type Options struct {
	// NoSync skips fsync after each append. Faster, but the last events can be
	// lost on a power cut (not on a process crash: the OS still has them).
	NoSync bool
	// Logger receives a warning when a torn last line is repaired.
	Logger *slog.Logger
}

// Open opens (or creates) the log at path and replays it into memory.
func Open(path string, opts Options) (*Store, error) {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, fmt.Errorf("eventstore: create dir: %w", err)
	}
	_, statErr := os.Stat(path)
	isNew := errors.Is(statErr, os.ErrNotExist)
	logFile, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600) //nolint:gosec // G304: the path comes from the operator's config
	if err != nil {
		return nil, fmt.Errorf("eventstore: open %s: %w", path, err)
	}
	// One process per file. The lock (lock_unix.go, lock_windows.go) is
	// released by the OS when the process dies, so a crash never leaves a
	// stale lock behind.
	if err := lockFile(logFile); err != nil {
		return nil, errors.Join(fmt.Errorf("eventstore: %s is in use by another process: %w", path, err), logFile.Close())
	}
	if isNew {
		// A new file's name lives in the directory. fsync the directory,
		// or a power cut can lose the logFile even after its data was synced.
		if err := syncDir(filepath.Dir(path)); err != nil {
			return nil, errors.Join(err, logFile.Close())
		}
	}
	idx := memory.NewIndex()
	good, err := load(logFile, idx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("eventstore: read %s: %w", path, err), logFile.Close())
	}
	// Anything after the last good line is a torn write from a crash:
	// cut it off so the next append starts on a clean line.
	info, err := logFile.Stat()
	if err != nil {
		return nil, errors.Join(err, logFile.Close())
	}
	if info.Size() > good {
		opts.Logger.Warn("eventstore: dropping torn tail", "path", path, "bytes", info.Size()-good)
		if err := logFile.Truncate(good); err != nil {
			return nil, errors.Join(fmt.Errorf("eventstore: truncate torn tail: %w", err), logFile.Close())
		}
	}
	if _, err := logFile.Seek(good, io.SeekStart); err != nil {
		return nil, errors.Join(err, logFile.Close())
	}
	return &Store{idx: idx, logFile: logFile, sync: !opts.NoSync, size: good}, nil
}

// Load implements eventstore.Store, from memory.
func (s *Store) Load(ctx context.Context, stream string) ([]eventstore.Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.usableLocked(ctx); err != nil {
		return nil, err
	}
	return s.idx.Load(stream), nil
}

// Streams implements eventstore.Store, from memory.
func (s *Store) Streams(ctx context.Context) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.usableLocked(ctx); err != nil {
		return nil, err
	}
	return s.idx.Streams(), nil
}

func (s *Store) usableLocked(ctx context.Context) error {
	if s.closed {
		return eventstore.ErrClosed
	}
	return ctx.Err()
}

// load reads records into mem and returns the byte offset after the last
// complete, valid line.
//
// Only the very last line may be broken (a crash mid-write leaves a partial
// line without "\n"). A broken line in the middle means real corruption, and
// guessing would be worse than stopping, so that is an error.
func load(r io.Reader, idx *memory.Index) (int64, error) {
	reader := bufio.NewReader(r)
	var offset int64
	for lineNo := 1; ; lineNo++ {
		line, err := reader.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			// line holds bytes without a trailing newline: a torn write.
			// Returning offset (not offset+len) tells the caller to cut it.
			return offset, nil
		}
		if err != nil {
			return 0, err
		}
		var rec eventstore.Record
		if err := json.Unmarshal(bytes.TrimSpace(line), &rec); err != nil {
			return 0, fmt.Errorf("line %d: %w", lineNo, err)
		}
		want := idx.Version(rec.Stream) + 1
		if rec.Version != want {
			return 0, fmt.Errorf("line %d: stream %s version %d, want %d", lineNo, rec.Stream, rec.Version, want)
		}
		idx.Commit(rec.Stream, []eventstore.Record{rec}) // no other goroutine sees idx yet
		offset += int64(len(line))
	}
}

// Append implements eventstore.Store: check, write to disk, then update memory.
// Memory is updated only after the write succeeded, so readers never see an
// event that is not on disk.
func (s *Store) Append(ctx context.Context, stream string, expected int64, events ...eventstore.Event) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usableLocked(ctx); err != nil {
		return 0, err
	}
	if s.broken != nil {
		return 0, fmt.Errorf("eventstore: log unusable after failed rollback: %w", s.broken)
	}
	recs, err := s.idx.Prepare(stream, expected, events, time.Now())
	if err != nil {
		return 0, err
	}
	var buf bytes.Buffer
	for _, r := range recs {
		line, err := json.Marshal(r)
		if err != nil {
			return 0, fmt.Errorf("eventstore: marshal: %w", err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	// One write call for the whole batch. If the process dies halfway,
	// complete lines may stay and the torn last one is dropped on Open.
	// So a multi-event batch is not strictly atomic on disk; the relay
	// appends one event at a time, and the DynamoDB store will use a
	// transaction for real batches.
	if _, err := s.logFile.Write(buf.Bytes()); err != nil {
		s.rollbackLocked()
		return 0, fmt.Errorf("eventstore: write: %w", err)
	}
	if s.sync {
		if err := s.logFile.Sync(); err != nil {
			// After a failed fsync the kernel may or may not have the data;
			// we cut it and report failure. A caller told "failed" may then
			// see the event survive anyway if the truncate itself is lost.
			// Every serious database has this corner; retries must be safe.
			s.rollbackLocked()
			return 0, fmt.Errorf("eventstore: fsync: %w", err)
		}
	}
	s.size += int64(buf.Len())
	s.idx.Commit(stream, recs)
	return recs[len(recs)-1].Version, nil
}

// rollbackLocked cuts a failed write off the file, so the next append does
// not land after half a line. If even that fails, the store refuses further
// writes: better to stop than to write a log we cannot read back.
func (s *Store) rollbackLocked() {
	if err := s.logFile.Truncate(s.size); err != nil {
		s.broken = err
		return
	}
	if _, err := s.logFile.Seek(s.size, io.SeekStart); err != nil {
		s.broken = err
	}
}

// Close implements eventstore.Store. Closing the file also releases the flock.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.logFile.Close()
}
