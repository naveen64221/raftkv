// Package kv is a replicated key-value store built on the raft package.
//
// Every operation, reads included, goes through the Raft log, so the store is
// linearizable: once a write is acknowledged, every later read on any node sees it.
package kv

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/naveen64221/raftkv/raft"
)

var (
	ErrNotFound = errors.New("key not found")
	ErrTimeout  = errors.New("timed out waiting for the cluster to commit")
	ErrLostLead = errors.New("leadership changed before the operation committed; retry")
)

type Op string

const (
	OpPut    Op = "put"
	OpDelete Op = "delete"
	OpGet    Op = "get"
)

// Command is what gets written to the Raft log.
type Command struct {
	ID    string `json:"id"` // unique per request: tells us our entry, not someone else's, committed
	Op    Op     `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

type result struct {
	id    string
	value string
	found bool
}

// Store applies committed commands to an in-memory map.
type Store struct {
	node    *raft.Node
	timeout time.Duration

	mu      sync.Mutex
	data    map[string]string
	waiters map[uint64]chan result
	applied uint64
	done    chan struct{}
}

func NewStore(node *raft.Node, timeout time.Duration) *Store {
	s := &Store{node: node, timeout: timeout, data: map[string]string{},
		waiters: map[uint64]chan result{}, done: make(chan struct{})}
	go s.applyLoop()
	return s
}

func (s *Store) Close() { close(s.done) }

func (s *Store) applyLoop() {
	for {
		select {
		case <-s.done:
			return
		case msg := <-s.node.ApplyCh():
			s.apply(msg)
		}
	}
}

func (s *Store) apply(msg raft.ApplyMsg) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applied = msg.Index
	var res result
	if msg.Command != nil { // nil = a new leader's no-op
		var cmd Command
		if err := json.Unmarshal(msg.Command, &cmd); err == nil {
			res.id = cmd.ID
			switch cmd.Op {
			case OpPut:
				s.data[cmd.Key] = cmd.Value
			case OpDelete:
				delete(s.data, cmd.Key)
			case OpGet:
				res.value, res.found = s.data[cmd.Key]
			}
		}
	}
	if ch, ok := s.waiters[msg.Index]; ok {
		ch <- res
		delete(s.waiters, msg.Index)
	}
}

// Execute proposes a command and waits until it is committed and applied.
func (s *Store) Execute(op Op, key, value string) (string, error) {
	cmd := Command{ID: newID(), Op: op, Key: key, Value: value}
	data, _ := json.Marshal(cmd)

	// Register the waiter before proposing so a fast commit cannot be missed.
	s.mu.Lock()
	index, _, err := s.node.Propose(data)
	if err != nil {
		s.mu.Unlock()
		return "", err
	}
	ch := make(chan result, 1)
	s.waiters[index] = ch
	s.mu.Unlock()

	select {
	case res := <-ch:
		// A different command at our index means we lost leadership and a new
		// leader overwrote our entry. Puts and deletes are idempotent, so retrying is safe.
		if res.id != cmd.ID {
			return "", ErrLostLead
		}
		if op == OpGet && !res.found {
			return "", ErrNotFound
		}
		return res.value, nil
	case <-time.After(s.timeout):
		s.mu.Lock()
		delete(s.waiters, index)
		s.mu.Unlock()
		return "", ErrTimeout
	}
}

func (s *Store) Put(key, value string) error    { _, err := s.Execute(OpPut, key, value); return err }
func (s *Store) Delete(key string) error        { _, err := s.Execute(OpDelete, key, ""); return err }
func (s *Store) Get(key string) (string, error) { return s.Execute(OpGet, key, "") }

// Snapshot returns a copy of the data (for debugging and tests).
func (s *Store) Snapshot() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make(map[string]string, len(s.data))
	for k, v := range s.data {
		cp[k] = v
	}
	return cp
}

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
