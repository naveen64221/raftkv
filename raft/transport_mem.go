package raft

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"
)

// MemNetwork connects nodes in one process. Tests use it to cut links, drop
// messages and add delay, which is how partitions and flaky networks are simulated.
type MemNetwork struct {
	mu       sync.Mutex
	nodes    map[string]*Node
	down     map[string]bool    // node disconnected from everyone
	cut      map[[2]string]bool // one-way link cut
	dropRate float64
	maxDelay time.Duration
}

var ErrUnreachable = errors.New("peer unreachable")

func NewMemNetwork() *MemNetwork {
	return &MemNetwork{nodes: map[string]*Node{}, down: map[string]bool{}, cut: map[[2]string]bool{}}
}

func (m *MemNetwork) Register(n *Node) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nodes[n.id] = n
}

func (m *MemNetwork) Remove(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.nodes, id)
}

// Disconnect isolates a node; Connect heals it.
func (m *MemNetwork) Disconnect(id string) { m.mu.Lock(); m.down[id] = true; m.mu.Unlock() }
func (m *MemNetwork) Connect(id string)    { m.mu.Lock(); delete(m.down, id); m.mu.Unlock() }

// IsDown reports whether a node is disconnected.
func (m *MemNetwork) IsDown(id string) bool { m.mu.Lock(); defer m.mu.Unlock(); return m.down[id] }

// Partition splits the cluster into groups that cannot talk to each other.
func (m *MemNetwork) Partition(groups ...[]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cut = map[[2]string]bool{}
	for i, a := range groups {
		for j, b := range groups {
			if i == j {
				continue
			}
			for _, x := range a {
				for _, y := range b {
					m.cut[[2]string{x, y}] = true
				}
			}
		}
	}
}

func (m *MemNetwork) Heal() { m.mu.Lock(); m.cut = map[[2]string]bool{}; m.mu.Unlock() }

// SetUnreliable drops a share of messages and delays the rest.
func (m *MemNetwork) SetUnreliable(dropRate float64, maxDelay time.Duration) {
	m.mu.Lock()
	m.dropRate, m.maxDelay = dropRate, maxDelay
	m.mu.Unlock()
}

func (m *MemNetwork) route(from, to string) (*Node, error) {
	m.mu.Lock()
	target, ok := m.nodes[to]
	blocked := !ok || m.down[from] || m.down[to] || m.cut[[2]string{from, to}]
	drop := m.dropRate > 0 && rand.Float64() < m.dropRate
	delay := time.Duration(0)
	if m.maxDelay > 0 {
		delay = time.Duration(rand.Int63n(int64(m.maxDelay)))
	}
	m.mu.Unlock()
	if blocked || drop {
		return nil, ErrUnreachable
	}
	time.Sleep(delay)
	return target, nil
}

// Transport returns the view of the network from one node.
func (m *MemNetwork) Transport(from string) Transport { return &memTransport{net: m, from: from} }

type memTransport struct {
	net  *MemNetwork
	from string
}

func (t *memTransport) RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error) {
	n, err := t.net.route(t.from, peer)
	if err != nil {
		return RequestVoteReply{}, err
	}
	reply := n.HandleRequestVote(args)
	if _, err := t.net.route(peer, t.from); err != nil { // the reply can be lost too
		return RequestVoteReply{}, err
	}
	return reply, ctx.Err()
}

func (t *memTransport) AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	n, err := t.net.route(t.from, peer)
	if err != nil {
		return AppendEntriesReply{}, err
	}
	reply := n.HandleAppendEntries(args)
	if _, err := t.net.route(peer, t.from); err != nil {
		return AppendEntriesReply{}, err
	}
	return reply, ctx.Err()
}
