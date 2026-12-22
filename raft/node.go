package raft

import (
	"context"
	"errors"
	"log/slog"
	"math/rand"
	"sync"
	"time"
)

// Config tunes timing. Election timeouts are randomized in [Min, Max) so that
// nodes rarely time out together and split the vote.
type Config struct {
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	RPCTimeout         time.Duration
	Logger             *slog.Logger
}

func DefaultConfig() Config {
	return Config{
		ElectionTimeoutMin: 300 * time.Millisecond,
		ElectionTimeoutMax: 600 * time.Millisecond,
		HeartbeatInterval:  75 * time.Millisecond,
		RPCTimeout:         200 * time.Millisecond,
	}
}

var ErrNotLeader = errors.New("not the leader")

// Node is one Raft server.
type Node struct {
	mu sync.Mutex

	id        string
	peers     []string
	transport Transport
	storage   Storage
	cfg       Config
	log       *slog.Logger

	// Persistent state (saved before replying to RPCs).
	currentTerm uint64
	votedFor    string
	entries     []Entry // entries[0] is a sentinel {Index: 0, Term: 0}

	// Volatile state.
	state       State
	leaderID    string
	commitIndex uint64
	lastApplied uint64

	// Leader-only state, reset on election.
	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	electionDeadline time.Time
	lastBroadcast    time.Time

	applyCh   chan ApplyMsg
	applyCond *sync.Cond
	stopCh    chan struct{}
	stopped   bool
	wg        sync.WaitGroup
}

// NewNode loads persisted state (if any) and returns a stopped node; call Start.
func NewNode(id string, peers []string, transport Transport, storage Storage, cfg Config) (*Node, error) {
	if cfg.ElectionTimeoutMin == 0 {
		cfg = DefaultConfig()
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	n := &Node{
		id:        id,
		peers:     append([]string(nil), peers...),
		transport: transport,
		storage:   storage,
		cfg:       cfg,
		log:       logger.With("node", id),
		entries:   []Entry{{}},
		state:     Follower,
		applyCh:   make(chan ApplyMsg, 256),
		stopCh:    make(chan struct{}),
	}
	n.applyCond = sync.NewCond(&n.mu)
	saved, ok, err := storage.Load()
	if err != nil {
		return nil, err
	}
	if ok {
		n.currentTerm, n.votedFor = saved.CurrentTerm, saved.VotedFor
		n.entries = append(n.entries, saved.Log...)
	}
	return n, nil
}

// ApplyCh delivers committed entries in log order, exactly once per node lifetime.
func (n *Node) ApplyCh() <-chan ApplyMsg { return n.applyCh }

func (n *Node) ID() string { return n.id }

// Run starts the timer and apply loops.
func (n *Node) Run() {
	n.mu.Lock()
	n.resetElectionTimer()
	n.mu.Unlock()
	n.wg.Add(2)
	go n.ticker()
	go n.applier()
}

// Stop halts the node. Persisted state stays in storage, so a new Node with the
// same storage resumes like a restarted server.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	close(n.stopCh)
	n.applyCond.Broadcast()
	n.mu.Unlock()
	n.wg.Wait()
}

// Propose appends a command to the leader's log. It returns immediately; the
// command is committed once a majority has stored it, then appears on ApplyCh.
func (n *Node) Propose(command []byte) (index, term uint64, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state != Leader || n.stopped {
		return 0, 0, ErrNotLeader
	}
	e := Entry{Index: n.lastIndex() + 1, Term: n.currentTerm, Command: command}
	n.entries = append(n.entries, e)
	n.persistAppend([]Entry{e})
	n.matchIndex[n.id] = e.Index
	n.broadcastAppend() // replicate now instead of waiting for the next heartbeat
	return e.Index, e.Term, nil
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{ID: n.id, State: n.state.String(), Term: n.currentTerm, Leader: n.leaderID,
		CommitIndex: n.commitIndex, LastApplied: n.lastApplied, LastIndex: n.lastIndex()}
}

// ---- helpers (caller holds n.mu) ------------------------------------------

func (n *Node) lastIndex() uint64 { return n.entries[len(n.entries)-1].Index }
func (n *Node) lastTerm() uint64  { return n.entries[len(n.entries)-1].Term }
func (n *Node) termAt(i uint64) uint64 {
	return n.entries[i].Term // log index == slice index (no compaction yet)
}
func (n *Node) majority() int { return (len(n.peers)+1)/2 + 1 }

// Persistence helpers. A stopped node must never write: after a restart its
// storage belongs to the new node. Losing durability silently would break
// safety, so storage errors crash the node loudly instead.
func (n *Node) persistState() {
	if n.stopped {
		return
	}
	if err := n.storage.SetState(n.currentTerm, n.votedFor); err != nil {
		panic("raft: saving term/vote failed: " + err.Error())
	}
}

func (n *Node) persistAppend(entries []Entry) {
	if n.stopped {
		return
	}
	if err := n.storage.Append(entries); err != nil {
		panic("raft: appending to log failed: " + err.Error())
	}
}

func (n *Node) persistTruncate(after uint64) {
	if n.stopped {
		return
	}
	if err := n.storage.TruncateAfter(after); err != nil {
		panic("raft: truncating log failed: " + err.Error())
	}
}

func (n *Node) resetElectionTimer() {
	spread := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin
	n.electionDeadline = time.Now().Add(n.cfg.ElectionTimeoutMin + time.Duration(rand.Int63n(int64(spread)+1)))
}

func (n *Node) becomeFollower(term uint64) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		n.persistState()
	}
	if n.state != Follower {
		n.log.Info("became follower", "term", n.currentTerm)
	}
	n.state = Follower
}

// ---- timers -----------------------------------------------------------------

func (n *Node) ticker() {
	defer n.wg.Done()
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-t.C:
		}
		n.mu.Lock()
		switch {
		case n.state == Leader && time.Since(n.lastBroadcast) >= n.cfg.HeartbeatInterval:
			n.broadcastAppend()
		case n.state != Leader && time.Now().After(n.electionDeadline):
			n.startElection()
		}
		n.mu.Unlock()
	}
}

// ---- elections (Raft §5.2, §5.4.1) --------------------------------------------

func (n *Node) startElection() {
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.leaderID = ""
	n.persistState()
	n.resetElectionTimer()
	term := n.currentTerm
	args := RequestVoteArgs{Term: term, CandidateID: n.id, LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm()}
	n.log.Info("starting election", "term", term)

	votes := 1
	if votes >= n.majority() { // single-node cluster
		n.becomeLeader()
		return
	}
	for _, peer := range n.peers {
		go func(peer string) {
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RPCTimeout)
			defer cancel()
			reply, err := n.transport.RequestVote(ctx, peer, args)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term)
				return
			}
			if n.state != Candidate || n.currentTerm != term || !reply.VoteGranted {
				return
			}
			votes++
			if votes >= n.majority() {
				n.becomeLeader()
			}
		}(peer)
	}
}

func (n *Node) becomeLeader() {
	n.state = Leader
	n.leaderID = n.id
	n.nextIndex = make(map[string]uint64)
	n.matchIndex = make(map[string]uint64)
	for _, p := range n.peers {
		n.nextIndex[p] = n.lastIndex() + 1
		n.matchIndex[p] = 0
	}
	// A no-op entry from the new term lets the leader commit entries from
	// earlier terms (Raft §5.4.2) and makes reads through the log linearizable.
	noop := Entry{Index: n.lastIndex() + 1, Term: n.currentTerm}
	n.entries = append(n.entries, noop)
	n.persistAppend([]Entry{noop})
	n.matchIndex[n.id] = n.lastIndex()
	n.log.Info("became leader", "term", n.currentTerm)
	n.broadcastAppend()
}

// HandleRequestVote is the RequestVote RPC handler.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm}
	}
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
		n.leaderID = ""
	}
	// Election restriction: only vote for a candidate whose log is at least as up to date.
	upToDate := args.LastLogTerm > n.lastTerm() ||
		(args.LastLogTerm == n.lastTerm() && args.LastLogIndex >= n.lastIndex())
	if (n.votedFor == "" || n.votedFor == args.CandidateID) && upToDate {
		n.votedFor = args.CandidateID
		n.persistState()
		n.resetElectionTimer()
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
	}
	return RequestVoteReply{Term: n.currentTerm}
}

// ---- log replication (Raft §5.3) -------------------------------------------------

func (n *Node) broadcastAppend() {
	n.lastBroadcast = time.Now()
	for _, peer := range n.peers {
		n.sendAppend(peer)
	}
}

func (n *Node) sendAppend(peer string) {
	next := n.nextIndex[peer]
	if next < 1 {
		next = 1
	}
	prev := next - 1
	args := AppendEntriesArgs{
		Term: n.currentTerm, LeaderID: n.id, PrevLogIndex: prev, PrevLogTerm: n.termAt(prev),
		Entries: append([]Entry(nil), n.entries[next:]...), LeaderCommit: n.commitIndex,
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RPCTimeout)
		defer cancel()
		reply, err := n.transport.AppendEntries(ctx, peer, args)
		if err != nil {
			return
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if reply.Term > n.currentTerm {
			n.becomeFollower(reply.Term)
			n.leaderID = ""
			return
		}
		if n.state != Leader || n.currentTerm != args.Term {
			return // stale reply from an older term
		}
		if reply.Success {
			match := args.PrevLogIndex + uint64(len(args.Entries))
			if match > n.matchIndex[peer] {
				n.matchIndex[peer] = match
				n.nextIndex[peer] = match + 1
				n.advanceCommit()
			}
			return
		}
		// Back off using the follower's hint.
		next := reply.ConflictIndex
		if reply.ConflictTerm != 0 {
			for i := n.lastIndex(); i > 0; i-- {
				if n.termAt(i) == reply.ConflictTerm {
					next = i + 1
					break
				}
			}
		}
		if next < 1 {
			next = 1
		}
		if next < n.nextIndex[peer] {
			n.nextIndex[peer] = next
			n.sendAppend(peer) // retry right away
		}
	}()
}

// advanceCommit commits the highest index stored on a majority, but only for
// entries from the current term (Raft §5.4.2, Figure 8).
func (n *Node) advanceCommit() {
	for idx := n.lastIndex(); idx > n.commitIndex; idx-- {
		if n.termAt(idx) != n.currentTerm {
			break
		}
		count := 0
		for _, m := range n.matchIndex {
			if m >= idx {
				count++
			}
		}
		if count >= n.majority() {
			n.commitIndex = idx
			n.applyCond.Broadcast()
			return
		}
	}
}

// HandleAppendEntries is the AppendEntries RPC handler.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if args.Term < n.currentTerm {
		return AppendEntriesReply{Term: n.currentTerm}
	}
	n.becomeFollower(args.Term)
	n.leaderID = args.LeaderID
	n.resetElectionTimer()

	// Consistency check: our log must contain PrevLogIndex with PrevLogTerm.
	if args.PrevLogIndex > n.lastIndex() {
		return AppendEntriesReply{Term: n.currentTerm, ConflictIndex: n.lastIndex() + 1}
	}
	if t := n.termAt(args.PrevLogIndex); t != args.PrevLogTerm {
		first := args.PrevLogIndex
		for first > 1 && n.termAt(first-1) == t {
			first--
		}
		return AppendEntriesReply{Term: n.currentTerm, ConflictIndex: first, ConflictTerm: t}
	}

	// Append new entries. Only truncate on a real conflict, so a delayed,
	// shorter RPC can never erase entries we already accepted.
	for i, e := range args.Entries {
		if e.Index <= n.lastIndex() {
			if n.termAt(e.Index) == e.Term {
				continue
			}
			n.entries = n.entries[:e.Index]
			n.persistTruncate(e.Index - 1)
		}
		n.entries = append(n.entries, args.Entries[i:]...)
		n.persistAppend(args.Entries[i:])
		break
	}

	if args.LeaderCommit > n.commitIndex {
		lastNew := args.PrevLogIndex + uint64(len(args.Entries))
		n.commitIndex = min(args.LeaderCommit, lastNew)
		n.applyCond.Broadcast()
	}
	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}

// ---- applying committed entries -----------------------------------------------------

func (n *Node) applier() {
	defer n.wg.Done()
	for {
		n.mu.Lock()
		for n.lastApplied >= n.commitIndex && !n.stopped {
			n.applyCond.Wait()
		}
		if n.stopped {
			n.mu.Unlock()
			return
		}
		var batch []ApplyMsg
		for n.lastApplied < n.commitIndex {
			n.lastApplied++
			e := n.entries[n.lastApplied]
			batch = append(batch, ApplyMsg{Index: e.Index, Term: e.Term, Command: e.Command})
		}
		n.mu.Unlock()
		for _, msg := range batch {
			select {
			case n.applyCh <- msg:
			case <-n.stopCh:
				return
			}
		}
	}
}
