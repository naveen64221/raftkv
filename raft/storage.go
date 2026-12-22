package raft

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// PersistentState must survive crashes (Raft Figure 2): it is saved before a
// node answers any RPC or acknowledges an entry.
type PersistentState struct {
	CurrentTerm uint64  `json:"current_term"`
	VotedFor    string  `json:"voted_for"`
	Log         []Entry `json:"log"` // without the index-0 sentinel
}

// Storage is incremental: appends cost O(new entries), not O(whole log).
type Storage interface {
	SetState(term uint64, votedFor string) error
	Append(entries []Entry) error
	TruncateAfter(index uint64) error // drop every entry with Index > index
	Load() (PersistentState, bool, error)
}

// ---- in memory (tests) ------------------------------------------------------

// MemoryStorage keeps state in memory. Tests reuse one across "restarts".
type MemoryStorage struct {
	mu   sync.Mutex
	has  bool
	term uint64
	vote string
	log  []Entry
}

func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

func (m *MemoryStorage) SetState(term uint64, votedFor string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.has, m.term, m.vote = true, term, votedFor
	return nil
}

func (m *MemoryStorage) Append(entries []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.has = true
	m.log = append(m.log, entries...)
	return nil
}

func (m *MemoryStorage) TruncateAfter(index uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.log = append([]Entry(nil), m.log[:min(int(index), len(m.log))]...)
	return nil
}

func (m *MemoryStorage) Load() (PersistentState, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return PersistentState{CurrentTerm: m.term, VotedFor: m.vote, Log: append([]Entry(nil), m.log...)}, m.has, nil
}

// ---- on disk ----------------------------------------------------------------------

// FileStorage is a small write-ahead log:
//   - state.json holds term and vote, replaced atomically (temp file, fsync, rename);
//   - log.jsonl holds one entry per line, appended and fsynced before Append returns.
//
// Truncation (rare: only when a follower had entries a new leader overrode)
// rewrites log.jsonl atomically. A torn last line from a crash mid-append is
// ignored on load: that entry was never acknowledged, so dropping it is safe.
type FileStorage struct {
	mu       sync.Mutex
	dir      string
	logFile  *os.File
	logCount uint64
}

func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &FileStorage{dir: dir}, nil
}

// Close releases the open log file. Windows cannot replace or delete a file
// that is still open, so callers must Close before another instance opens the dir.
func (f *FileStorage) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.logFile == nil {
		return nil
	}
	err := f.logFile.Close()
	f.logFile = nil
	return err
}

func (f *FileStorage) statePath() string { return filepath.Join(f.dir, "state.json") }
func (f *FileStorage) logPath() string   { return filepath.Join(f.dir, "log.jsonl") }

func (f *FileStorage) SetState(term uint64, votedFor string) error {
	data, _ := json.Marshal(struct {
		Term uint64 `json:"current_term"`
		Vote string `json:"voted_for"`
	}{term, votedFor})
	return writeFileAtomic(f.statePath(), data)
}

func (f *FileStorage) openLog() error {
	if f.logFile != nil {
		return nil
	}
	file, err := os.OpenFile(f.logPath(), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	f.logFile = file
	return nil
}

func (f *FileStorage) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.openLog(); err != nil {
		return err
	}
	w := bufio.NewWriter(f.logFile)
	enc := json.NewEncoder(w) // Encode adds the newline
	for _, e := range entries {
		if err := enc.Encode(e); err != nil {
			return err
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	f.logCount += uint64(len(entries))
	return f.logFile.Sync()
}

func (f *FileStorage) TruncateAfter(index uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	entries, _, err := f.readLog()
	if err != nil {
		return err
	}
	if uint64(len(entries)) <= index {
		return nil
	}
	if f.logFile != nil {
		f.logFile.Close()
		f.logFile = nil
	}
	var buf []byte
	for _, e := range entries[:index] {
		line, _ := json.Marshal(e)
		buf = append(append(buf, line...), '\n')
	}
	f.logCount = index
	return writeFileAtomic(f.logPath(), buf)
}

// readLog returns the valid entries and whether a torn tail was found.
func (f *FileStorage) readLog() ([]Entry, bool, error) {
	file, err := os.Open(f.logPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer file.Close()
	var entries []Entry
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 16<<20)
	for scanner.Scan() {
		var e Entry
		if err := json.Unmarshal(scanner.Bytes(), &e); err != nil {
			return entries, true, nil // torn final write from a crash
		}
		entries = append(entries, e)
	}
	return entries, false, scanner.Err()
}

func (f *FileStorage) Load() (PersistentState, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var s PersistentState
	has := false
	data, err := os.ReadFile(f.statePath())
	switch {
	case err == nil:
		var st struct {
			Term uint64 `json:"current_term"`
			Vote string `json:"voted_for"`
		}
		if err := json.Unmarshal(data, &st); err != nil {
			return s, false, err
		}
		s.CurrentTerm, s.VotedFor, has = st.Term, st.Vote, true
	case !errors.Is(err, os.ErrNotExist):
		return s, false, err
	}
	entries, torn, err := f.readLog()
	if err != nil {
		return s, false, err
	}
	if torn { // rewrite without the partial line so later appends start on a clean line
		if f.logFile != nil { // Windows refuses to rename over an open file
			f.logFile.Close()
			f.logFile = nil
		}
		var buf []byte
		for _, e := range entries {
			line, _ := json.Marshal(e)
			buf = append(append(buf, line...), '\n')
		}
		if err := writeFileAtomic(f.logPath(), buf); err != nil {
			return s, false, err
		}
	}
	if len(entries) > 0 {
		has = true
	}
	s.Log = entries
	f.logCount = uint64(len(entries))
	return s, has, nil
}

func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	file, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
