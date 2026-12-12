package eventstore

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
	"syscall"
)

// File is a Store backed by one append-only JSON Lines file: one Record per
// line, all streams interleaved. On Open it reads the whole file into a
// Memory index; reads are served from memory, writes go to disk first.
//
// It is meant for local runs and demos: one process, one file. It survives
// a restart (that is its whole point) and a crash in the middle of a write.
type File struct {
	// idx is the in-memory copy of the file. A named field, not an embedded
	// *Memory: embedding would also promote Memory.Append, and a caller
	// could write to memory only, skipping the disk. File uses idx's lock,
	// so the disk write and the index update happen as one step.
	idx  *Memory
	f    *os.File
	sync bool
	size int64 // bytes of complete lines on disk
	// broken is set when a failed write could not be rolled back.
	broken error
}

// FileOptions tune File.
type FileOptions struct {
	// NoSync skips fsync after each append. Faster, but the last events can be
	// lost on a power cut (not on a process crash: the OS still has them).
	NoSync bool
	// Logger receives a warning when a torn last line is repaired.
	Logger *slog.Logger
}

// OpenFile opens (or creates) the log at path and replays it into memory.
func OpenFile(path string, opts FileOptions) (*File, error) {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, fmt.Errorf("eventstore: create dir: %w", err)
	}
	_, statErr := os.Stat(path)
	isNew := errors.Is(statErr, os.ErrNotExist)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600) //nolint:gosec // G304: the path comes from the operator's config
	if err != nil {
		return nil, fmt.Errorf("eventstore: open %s: %w", path, err)
	}
	// One process per file. flock is advisory and released by the kernel
	// when the process dies, so a crash never leaves a stale lock.
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("eventstore: %s is in use by another process: %w", path, err), file.Close())
	}
	if isNew {
		// A new file's name lives in the directory. fsync the directory,
		// or a power cut can lose the file even after its data was synced.
		if err := syncDir(filepath.Dir(path)); err != nil {
			return nil, errors.Join(err, file.Close())
		}
	}
	mem := NewMemory()
	good, err := load(file, mem)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("eventstore: read %s: %w", path, err), file.Close())
	}
	// Anything after the last good line is a torn write from a crash:
	// cut it off so the next append starts on a clean line.
	info, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if info.Size() > good {
		opts.Logger.Warn("eventstore: dropping torn tail", "path", path, "bytes", info.Size()-good)
		if err := file.Truncate(good); err != nil {
			return nil, errors.Join(fmt.Errorf("eventstore: truncate torn tail: %w", err), file.Close())
		}
	}
	if _, err := file.Seek(good, io.SeekStart); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return &File{idx: mem, f: file, sync: !opts.NoSync, size: good}, nil
}

func syncDir(dir string) error {
	dirFile, err := os.Open(dir) //nolint:gosec // G304: the path comes from the operator's config
	if err != nil {
		return fmt.Errorf("eventstore: open dir: %w", err)
	}
	if err := dirFile.Sync(); err != nil {
		return errors.Join(fmt.Errorf("eventstore: fsync dir: %w", err), dirFile.Close())
	}
	return dirFile.Close()
}

// Load implements Store, from memory.
func (s *File) Load(ctx context.Context, stream string) ([]Record, error) {
	return s.idx.Load(ctx, stream)
}

// load reads records into mem and returns the byte offset after the last
// complete, valid line.
//
// Only the very last line may be broken (a crash mid-write leaves a partial
// line without "\n"). A broken line in the middle means real corruption, and
// guessing would be worse than stopping, so that is an error.
func load(r io.Reader, mem *Memory) (int64, error) {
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
		var rec Record
		if err := json.Unmarshal(bytes.TrimSpace(line), &rec); err != nil {
			return 0, fmt.Errorf("line %d: %w", lineNo, err)
		}
		want := int64(len(mem.streams[rec.Stream])) + 1
		if rec.Version != want {
			return 0, fmt.Errorf("line %d: stream %s version %d, want %d", lineNo, rec.Stream, rec.Version, want)
		}
		mem.commitLocked(rec.Stream, []Record{rec}) // no other goroutine sees mem yet
		offset += int64(len(line))
	}
}

// Append implements Store: check, write to disk, then update memory.
// Memory is updated only after the write succeeded, so readers never see an
// event that is not on disk.
func (s *File) Append(ctx context.Context, stream string, expected int64, events ...Event) (int64, error) {
	s.idx.mu.Lock()
	defer s.idx.mu.Unlock()
	if s.broken != nil {
		return 0, fmt.Errorf("eventstore: log unusable after failed rollback: %w", s.broken)
	}
	recs, err := s.idx.prepareLocked(ctx, stream, expected, events)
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
	if _, err := s.f.Write(buf.Bytes()); err != nil {
		s.rollbackLocked()
		return 0, fmt.Errorf("eventstore: write: %w", err)
	}
	if s.sync {
		if err := s.f.Sync(); err != nil {
			// After a failed fsync the kernel may or may not have the data;
			// we cut it and report failure. A caller told "failed" may then
			// see the event survive anyway if the truncate itself is lost.
			// Every serious database has this corner; retries must be safe.
			s.rollbackLocked()
			return 0, fmt.Errorf("eventstore: fsync: %w", err)
		}
	}
	s.size += int64(buf.Len())
	s.idx.commitLocked(stream, recs)
	return recs[len(recs)-1].Version, nil
}

// rollbackLocked cuts a failed write off the file, so the next append does
// not land after half a line. If even that fails, the store refuses further
// writes: better to stop than to write a log we cannot read back.
func (s *File) rollbackLocked() {
	if err := s.f.Truncate(s.size); err != nil {
		s.broken = err
		return
	}
	if _, err := s.f.Seek(s.size, io.SeekStart); err != nil {
		s.broken = err
	}
}

// Close implements Store. Closing the file also releases the flock.
func (s *File) Close() error {
	s.idx.mu.Lock()
	defer s.idx.mu.Unlock()
	if s.idx.closed {
		return nil
	}
	s.idx.closed = true
	return s.f.Close()
}
