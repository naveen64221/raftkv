package raft

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// testCluster runs N nodes on a MemNetwork and records what each node applies.
type testCluster struct {
	t        *testing.T
	net      *MemNetwork
	ids      []string
	nodes    map[string]*Node
	storages map[string]*MemoryStorage

	mu      sync.Mutex
	applied map[string][]ApplyMsg
	gen     map[string]int // bumps on restart so a dead node's late messages are ignored
}

func fastConfig() Config {
	return Config{
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  40 * time.Millisecond,
		RPCTimeout:         100 * time.Millisecond,
	}
}

func newCluster(t *testing.T, size int) *testCluster {
	t.Helper()
	c := &testCluster{t: t, net: NewMemNetwork(), nodes: map[string]*Node{},
		storages: map[string]*MemoryStorage{}, applied: map[string][]ApplyMsg{}, gen: map[string]int{}}
	for i := 1; i <= size; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i))
	}
	for _, id := range c.ids {
		c.storages[id] = NewMemoryStorage()
		c.start(id)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.Stop()
		}
	})
	return c
}

func (c *testCluster) peersOf(id string) []string {
	var peers []string
	for _, p := range c.ids {
		if p != id {
			peers = append(peers, p)
		}
	}
	return peers
}

// start (re)creates a node from its storage, like a server process starting.
func (c *testCluster) start(id string) {
	n, err := NewNode(id, c.peersOf(id), c.net.Transport(id), c.storages[id], fastConfig())
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.applied[id] = nil // the state machine is rebuilt from the log after a restart
	c.gen[id]++
	gen := c.gen[id]
	c.mu.Unlock()
	c.nodes[id] = n
	c.net.Register(n)
	n.Run()
	go func() {
		for {
			select {
			case msg := <-n.ApplyCh():
				c.mu.Lock()
				if c.gen[id] == gen {
					c.applied[id] = append(c.applied[id], msg)
				}
				c.mu.Unlock()
			case <-n.stopCh:
				return
			}
		}
	}()
}

// crash stops a node; its storage survives.
func (c *testCluster) crash(id string) {
	c.net.Remove(id)
	c.nodes[id].Stop()
	delete(c.nodes, id)
}

// leader waits until exactly one live, connected node leads, and returns it.
func (c *testCluster) leader() *Node {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		leadersByTerm := map[uint64][]*Node{}
		var newest uint64
		for _, n := range c.nodes {
			c.net.mu.Lock()
			down := c.net.down[n.id]
			c.net.mu.Unlock()
			if down {
				continue
			}
			if s := n.Status(); s.State == "leader" {
				leadersByTerm[s.Term] = append(leadersByTerm[s.Term], n)
				newest = max(newest, s.Term)
			}
		}
		for term, ls := range leadersByTerm {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders", term, len(ls))
			}
		}
		if newest > 0 {
			return leadersByTerm[newest][0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader elected")
	return nil
}

// leaderIn waits for a leader that is one of ids.
func (c *testCluster) leaderIn(ids []string) *Node {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		l := c.leader()
		for _, id := range ids {
			if l.id == id {
				return l
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("no leader among %v", ids)
	return nil
}

// propose submits a command to whoever leads, retrying through elections.
func (c *testCluster) propose(cmd string) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if idx, _, err := c.leader().Propose([]byte(cmd)); err == nil {
			return idx
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("could not propose %q", cmd)
	return 0
}

// waitApplied waits until `want` nodes applied cmd, and checks every node that
// applied anything at that index applied the same command (State Machine Safety).
func (c *testCluster) waitApplied(cmd string, want int) {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c.countApplied(cmd) >= want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("%q applied on %d nodes, want %d", cmd, c.countApplied(cmd), want)
}

func (c *testCluster) countApplied(cmd string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	for _, msgs := range c.applied {
		for _, m := range msgs {
			if string(m.Command) == cmd {
				count++
				break
			}
		}
	}
	return count
}

// checkLogsAgree verifies that all nodes applied identical commands at each index.
func (c *testCluster) checkLogsAgree() {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := map[uint64]string{}
	for id, msgs := range c.applied {
		for i, m := range msgs {
			if i > 0 && m.Index != msgs[i-1].Index+1 {
				c.t.Fatalf("%s applied out of order: %d after %d", id, m.Index, msgs[i-1].Index)
			}
			if prev, ok := seen[m.Index]; ok && prev != string(m.Command) {
				c.t.Fatalf("index %d: %s applied %q, another node applied %q", m.Index, id, m.Command, prev)
			}
			seen[m.Index] = string(m.Command)
		}
	}
}

// ---- tests -------------------------------------------------------------------

func TestElectsOneLeader(t *testing.T) {
	c := newCluster(t, 3)
	first := c.leader()
	time.Sleep(500 * time.Millisecond) // heartbeats must keep it in power
	if again := c.leader(); again.id != first.id || again.Status().Term != first.Status().Term {
		t.Fatalf("leader changed without failures: %s -> %s", first.id, again.id)
	}
}

func TestReElectionAfterLeaderCrash(t *testing.T) {
	c := newCluster(t, 3)
	old := c.leader()
	oldTerm := old.Status().Term
	c.crash(old.id)
	next := c.leader()
	if next.id == old.id || next.Status().Term <= oldTerm {
		t.Fatalf("expected a new leader in a higher term, got %s term %d", next.id, next.Status().Term)
	}
}

func TestNoLeaderWithoutMajority(t *testing.T) {
	c := newCluster(t, 3)
	l := c.leader()
	for _, id := range c.ids {
		if id != l.id {
			c.net.Disconnect(id)
		}
	}
	c.net.Disconnect(l.id)
	time.Sleep(800 * time.Millisecond)
	for _, n := range c.nodes {
		if n.Status().State == "leader" && n.id != l.id {
			t.Fatalf("%s became leader without a majority", n.id)
		}
	}
}

func TestReplicatesToAllNodes(t *testing.T) {
	c := newCluster(t, 5)
	for i := 0; i < 20; i++ {
		c.propose(fmt.Sprintf("cmd-%d", i))
	}
	c.waitApplied("cmd-19", 5)
	c.checkLogsAgree()
}

func TestMinorityCannotCommit(t *testing.T) {
	c := newCluster(t, 5)
	l := c.leader()
	c.propose("before")
	c.waitApplied("before", 5)

	// Leader plus one follower on one side, three nodes on the other.
	var minority, majority []string
	minority = append(minority, l.id)
	for _, id := range c.ids {
		if id == l.id {
			continue
		}
		if len(minority) < 2 {
			minority = append(minority, id)
		} else {
			majority = append(majority, id)
		}
	}
	c.net.Partition(minority, majority)
	if _, _, err := l.Propose([]byte("lost-write")); err != nil {
		t.Fatalf("old leader should still accept the proposal locally: %v", err)
	}
	time.Sleep(600 * time.Millisecond)
	if c.countApplied("lost-write") != 0 {
		t.Fatal("a write was committed by a minority")
	}

	// The majority side elects its own leader and keeps working.
	if _, _, err := c.leaderIn(majority).Propose([]byte("during-partition")); err != nil {
		t.Fatal(err)
	}
	c.waitApplied("during-partition", 3)

	// After healing, the old leader steps down and its uncommitted entry is discarded.
	c.net.Heal()
	c.propose("after-heal")
	c.waitApplied("after-heal", 5)
	if c.countApplied("lost-write") != 0 {
		t.Fatal("uncommitted entry from the old leader survived")
	}
	c.checkLogsAgree()
}

func TestFollowerCatchesUpAfterRejoin(t *testing.T) {
	c := newCluster(t, 3)
	l := c.leader()
	var lagging string
	for _, id := range c.ids {
		if id != l.id {
			lagging = id
			break
		}
	}
	c.net.Disconnect(lagging)
	for i := 0; i < 50; i++ {
		c.propose(fmt.Sprintf("while-away-%d", i))
	}
	c.waitApplied("while-away-49", 2)
	c.net.Connect(lagging)
	c.waitApplied("while-away-49", 3)
	c.checkLogsAgree()
}

func TestRestartRecoversFromStorage(t *testing.T) {
	c := newCluster(t, 3)
	for i := 0; i < 10; i++ {
		c.propose(fmt.Sprintf("durable-%d", i))
	}
	c.waitApplied("durable-9", 3)

	for _, id := range c.ids { // full cluster restart
		c.crash(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	c.leader()
	c.propose("after-restart")
	c.waitApplied("after-restart", 3)
	for i := 0; i < 10; i++ {
		if c.countApplied(fmt.Sprintf("durable-%d", i)) != 3 {
			t.Fatalf("durable-%d was lost across restart", i)
		}
	}
	c.checkLogsAgree()
}

func TestUnreliableNetwork(t *testing.T) {
	c := newCluster(t, 5)
	c.net.SetUnreliable(0.1, 10*time.Millisecond) // 10% of messages lost, random delays
	for i := 0; i < 30; i++ {
		c.propose(fmt.Sprintf("flaky-%d", i))
	}
	c.net.SetUnreliable(0, 0)
	c.propose("final")
	c.waitApplied("final", 5)
	c.checkLogsAgree()
}

func TestRepeatedLeaderCrashes(t *testing.T) {
	c := newCluster(t, 5)
	for round := 0; round < 4; round++ {
		l := c.leader()
		cmd := fmt.Sprintf("round-%d", round)
		c.propose(cmd)
		c.waitApplied(cmd, 3)
		c.crash(l.id)
		c.start(l.id) // comes back as a follower and catches up
	}
	c.propose("end")
	c.waitApplied("end", 5)
	c.checkLogsAgree()
}

func TestFileStorageRoundTrip(t *testing.T) {
	dir := t.TempDir()
	fs, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := fs.Load(); ok {
		t.Fatal("empty dir should have no state")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(fs.SetState(7, "n2"))
	must(fs.Append([]Entry{{Index: 1, Term: 6, Command: []byte("a")}, {Index: 2, Term: 6, Command: []byte("b")}}))
	must(fs.Append([]Entry{{Index: 3, Term: 7, Command: []byte("c")}}))
	must(fs.TruncateAfter(2)) // a new leader overrode entry 3
	must(fs.Append([]Entry{{Index: 3, Term: 8, Command: []byte("d")}}))
	must(fs.Close())

	reopened, _ := NewFileStorage(dir) // like a process restart
	defer reopened.Close()
	got, ok, err := reopened.Load()
	if err != nil || !ok || got.CurrentTerm != 7 || got.VotedFor != "n2" || len(got.Log) != 3 ||
		string(got.Log[2].Command) != "d" || got.Log[2].Term != 8 {
		t.Fatalf("round trip failed: %+v %v %v", got, ok, err)
	}
}

func TestFileStorageIgnoresTornWrite(t *testing.T) {
	dir := t.TempDir()
	fs, _ := NewFileStorage(dir)
	if err := fs.Append([]Entry{{Index: 1, Term: 1, Command: []byte("ok")}}); err != nil {
		t.Fatal(err)
	}
	fs.Close()
	// Simulate a crash in the middle of writing the next entry.
	f, _ := os.OpenFile(filepath.Join(dir, "log.jsonl"), os.O_APPEND|os.O_WRONLY, 0o644)
	_, _ = f.WriteString(`{"index":2,"term":1,"comm`)
	f.Close()

	reopened, _ := NewFileStorage(dir)
	got, _, err := reopened.Load()
	if err != nil || len(got.Log) != 1 {
		t.Fatalf("want 1 valid entry, got %d (%v)", len(got.Log), err)
	}
	// New appends must land on a clean line.
	if err := reopened.Append([]Entry{{Index: 2, Term: 2, Command: []byte("new")}}); err != nil {
		t.Fatal(err)
	}
	reopened.Close()
	again, _ := NewFileStorage(dir)
	defer again.Close()
	got, _, _ = again.Load()
	if len(got.Log) != 2 || string(got.Log[1].Command) != "new" {
		t.Fatalf("append after torn write failed: %+v", got.Log)
	}
}
