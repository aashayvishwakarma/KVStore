// Package wal implements a simple write-ahead log for Raft persistence.
//
// Layout on disk inside DataDir:
//   state.json       – currentTerm + votedFor (written atomically)
//   raft.log         – sequence of log entries (binary, append-only)
//   snapshot.bin     – latest snapshot (lastIncludedIndex/Term + raw bytes)
package wal

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// LogEntry is the on-disk representation of a single Raft log entry.
type LogEntry struct {
	Index   int64
	Term    int64
	Command []byte
}

// entryHeader is the fixed-size preamble for each entry in raft.log.
// Layout: [index int64][term int64][cmdLen int64] = 24 bytes.
const hdrSize = 24

type WAL struct {
	dir   string
	mu    sync.Mutex
	logFd *os.File // append-only file handle for raft.log
}

// Open opens (or creates) the WAL rooted at dir.
func Open(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lf, err := os.OpenFile(filepath.Join(dir, "raft.log"),
		os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	// Seek to end so subsequent Append calls extend the file.
	if _, err := lf.Seek(0, io.SeekEnd); err != nil {
		_ = lf.Close()
		return nil, err
	}
	return &WAL{dir: dir, logFd: lf}, nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.logFd != nil {
		return w.logFd.Close()
	}
	return nil
}

// ---- State (term + votedFor) ----

type persistedState struct {
	Term     int64  `json:"term"`
	VotedFor string `json:"voted_for"`
}

func (w *WAL) SaveState(term int64, votedFor string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	data, err := json.Marshal(persistedState{Term: term, VotedFor: votedFor})
	if err != nil {
		return err
	}
	tmp := filepath.Join(w.dir, "state.json.tmp")
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(w.dir, "state.json"))
}

func (w *WAL) LoadState() (term int64, votedFor string, err error) {
	data, err := os.ReadFile(filepath.Join(w.dir, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return 0, "", nil
	}
	if err != nil {
		return 0, "", err
	}
	var s persistedState
	if err := json.Unmarshal(data, &s); err != nil {
		return 0, "", err
	}
	return s.Term, s.VotedFor, nil
}

// ---- Log entries ----

// AppendEntries writes a slice of entries to the end of raft.log.
func (w *WAL) AppendEntries(entries []LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	var hdr [hdrSize]byte
	for _, e := range entries {
		binary.LittleEndian.PutUint64(hdr[0:8], uint64(e.Index))
		binary.LittleEndian.PutUint64(hdr[8:16], uint64(e.Term))
		binary.LittleEndian.PutUint64(hdr[16:24], uint64(len(e.Command)))
		if _, err := w.logFd.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := w.logFd.Write(e.Command); err != nil {
			return err
		}
	}
	return w.logFd.Sync()
}

// LoadEntries reads all entries from raft.log from the beginning.
func (w *WAL) LoadEntries() ([]LogEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	f, err := os.Open(filepath.Join(w.dir, "raft.log"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var entries []LogEntry
	var hdr [hdrSize]byte
	for {
		_, err := io.ReadFull(f, hdr[:])
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		idx := int64(binary.LittleEndian.Uint64(hdr[0:8]))
		term := int64(binary.LittleEndian.Uint64(hdr[8:16]))
		cmdLen := int64(binary.LittleEndian.Uint64(hdr[16:24]))
		cmd := make([]byte, cmdLen)
		if _, err := io.ReadFull(f, cmd); err != nil {
			break
		}
		entries = append(entries, LogEntry{Index: idx, Term: term, Command: cmd})
	}
	return entries, nil
}

// TruncateSuffix removes all entries with index >= fromIndex from raft.log
// by scanning the file to find the byte offset and then ftruncating.
func (w *WAL) TruncateSuffix(fromIndex int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Re-open for reading
	f, err := os.Open(filepath.Join(w.dir, "raft.log"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()

	var offset int64
	var hdr [hdrSize]byte
	for {
		pos, _ := f.Seek(0, io.SeekCurrent)
		_, err := io.ReadFull(f, hdr[:])
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		if err != nil {
			return err
		}
		idx := int64(binary.LittleEndian.Uint64(hdr[0:8]))
		cmdLen := int64(binary.LittleEndian.Uint64(hdr[16:24]))
		if idx >= fromIndex {
			offset = pos
			break
		}
		offset = pos + hdrSize + cmdLen
		if _, err := f.Seek(cmdLen, io.SeekCurrent); err != nil {
			break
		}
	}
	if offset == 0 {
		return nil
	}

	// Truncate the file and re-position our write fd.
	if err := w.logFd.Truncate(offset); err != nil {
		return err
	}
	_, err = w.logFd.Seek(offset, io.SeekStart)
	return err
}

// ---- Snapshot ----

type snapshotHeader struct {
	LastIndex int64 `json:"last_index"`
	LastTerm  int64 `json:"last_term"`
}

// SaveSnapshot atomically writes a snapshot to disk.
func (w *WAL) SaveSnapshot(lastIndex, lastTerm int64, data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	hdr, err := json.Marshal(snapshotHeader{LastIndex: lastIndex, LastTerm: lastTerm})
	if err != nil {
		return err
	}
	// Format: [4-byte header length][header JSON][raw data]
	tmp := filepath.Join(w.dir, "snapshot.bin.tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	defer f.Close()

	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(hdr)))
	if _, err := f.Write(lenBuf[:]); err != nil {
		return err
	}
	if _, err := f.Write(hdr); err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	f.Close()
	return os.Rename(tmp, filepath.Join(w.dir, "snapshot.bin"))
}

// LoadSnapshot reads the latest snapshot. Returns zero values if none exists.
func (w *WAL) LoadSnapshot() (lastIndex, lastTerm int64, data []byte, err error) {
	b, err := os.ReadFile(filepath.Join(w.dir, "snapshot.bin"))
	if errors.Is(err, os.ErrNotExist) {
		return 0, 0, nil, nil
	}
	if err != nil {
		return 0, 0, nil, err
	}
	if len(b) < 4 {
		return 0, 0, nil, nil
	}
	hdrLen := binary.LittleEndian.Uint32(b[:4])
	if int(4+hdrLen) > len(b) {
		return 0, 0, nil, nil
	}
	var sh snapshotHeader
	if err := json.Unmarshal(b[4:4+hdrLen], &sh); err != nil {
		return 0, 0, nil, err
	}
	return sh.LastIndex, sh.LastTerm, b[4+hdrLen:], nil
}
