package kv

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/naveen64221/raftkv/raft"
)

func fastConfig() raft.Config {
	return raft.Config{ElectionTimeoutMin: 150 * time.Millisecond, ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval: 40 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
}

type memCluster struct {
	net    *raft.MemNetwork
	ids    []string
	nodes  map[string]*raft.Node
	stores map[string]*Store
}

func newMemCluster(t *testing.T, size int) *memCluster {
	t.Helper()
	c := &memCluster{net: raft.NewMemNetwork(), nodes: map[string]*raft.Node{}, stores: map[string]*Store{}}
	for i := 1; i <= size; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i))
	}
	for _, id := range c.ids {
		var peers []string
		for _, p := range c.ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		n, err := raft.NewNode(id, peers, c.net.Transport(id), raft.NewMemoryStorage(), fastConfig())
		if err != nil {
			t.Fatal(err)
		}
		c.net.Register(n)
		n.Run()
		c.nodes[id] = n
		c.stores[id] = NewStore(n, 2*time.Second)
	}
	t.Cleanup(func() {
		for id, n := range c.nodes {
			n.Stop()
			c.stores[id].Close()
		}
	})
	return c
}

// do runs an operation on the current leader, retrying through elections,
// the way a real client would.
func (c *memCluster) do(t *testing.T, op Op, key, value string) (string, error) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for id, n := range c.nodes {
			if n.Status().State != "leader" || c.net.IsDown(id) {
				continue
			}
			v, err := c.stores[id].Execute(op, key, value)
			if err == nil || errors.Is(err, ErrNotFound) {
				return v, err
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s %s did not succeed", op, key)
	return "", nil
}

func TestPutGetDelete(t *testing.T) {
	c := newMemCluster(t, 3)
	if _, err := c.do(t, OpPut, "city", "Dayton"); err != nil {
		t.Fatal(err)
	}
	if v, _ := c.do(t, OpGet, "city", ""); v != "Dayton" {
		t.Fatalf("got %q", v)
	}
	c.do(t, OpDelete, "city", "")
	if _, err := c.do(t, OpGet, "city", ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("want not found, got %v", err)
	}
}

func TestFollowerRejectsWrites(t *testing.T) {
	c := newMemCluster(t, 3)
	c.do(t, OpPut, "warmup", "1")
	for id, n := range c.nodes {
		if n.Status().State == "follower" {
			if err := c.stores[id].Put("k", "v"); !errors.Is(err, raft.ErrNotLeader) {
				t.Fatalf("follower accepted a write: %v", err)
			}
			return
		}
	}
}

func TestAllReplicasConverge(t *testing.T) {
	c := newMemCluster(t, 5)
	for i := 0; i < 50; i++ {
		c.do(t, OpPut, fmt.Sprintf("k%d", i%10), fmt.Sprintf("v%d", i))
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		var first map[string]string
		same := true
		for _, s := range c.stores {
			snap := s.Snapshot()
			if first == nil {
				first = snap
			} else if fmt.Sprint(snap) != fmt.Sprint(first) {
				same = false
			}
		}
		if same && first["k9"] == "v49" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("replicas did not converge to the same data")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Every acknowledged write must survive leader crashes, and each client must
// read its own latest write (no stale reads), even across leader changes.
// Writers keep going until two leaders have been crashed mid-traffic.
func TestNoAcknowledgedWriteLostAcrossLeaderCrashes(t *testing.T) {
	c := newMemCluster(t, 5)
	c.do(t, OpPut, "warmup", "1")

	stopWriting := make(chan struct{})
	crashes := 0
	go func() {
		defer close(stopWriting)
		for crashes < 2 {
			time.Sleep(200 * time.Millisecond)
			for id, n := range c.nodes {
				if n.Status().State == "leader" && !c.net.IsDown(id) {
					c.net.Disconnect(id) // the leader vanishes mid-traffic
					crashes++
					break
				}
			}
		}
		time.Sleep(300 * time.Millisecond) // keep writing under the new leader
	}()

	const clients = 4
	acked := make([]int, clients)
	var wg sync.WaitGroup
	for cl := 0; cl < clients; cl++ {
		wg.Add(1)
		go func(cl int) {
			defer wg.Done()
			key := fmt.Sprintf("client-%d", cl)
			for i := 1; ; i++ {
				select {
				case <-stopWriting:
					return
				default:
				}
				if _, err := c.do(t, OpPut, key, fmt.Sprint(i)); err != nil {
					t.Errorf("put failed: %v", err)
					return
				}
				acked[cl] = i
				v, err := c.do(t, OpGet, key, "")
				if err != nil || v != fmt.Sprint(i) {
					t.Errorf("stale read for %s: got %q (err %v), want %d", key, v, err, i)
					return
				}
			}
		}(cl)
	}
	wg.Wait()

	if crashes != 2 {
		t.Fatalf("expected 2 leader crashes, got %d", crashes)
	}
	total := 0
	for cl := 0; cl < clients; cl++ {
		v, _ := c.do(t, OpGet, fmt.Sprintf("client-%d", cl), "")
		if v != fmt.Sprint(acked[cl]) {
			t.Fatalf("client-%d: acknowledged %d, but the cluster has %q", cl, acked[cl], v)
		}
		total += acked[cl]
	}
	t.Logf("%d acknowledged writes across 2 leader crashes, none lost", total)
}

// TestHTTPCluster runs 3 real nodes over HTTP on localhost: the same code path as production.
func TestHTTPCluster(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	listeners := map[string]net.Listener{}
	peers := map[string]string{}
	for _, id := range ids {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id] = l
		peers[id] = "http://" + l.Addr().String()
	}
	for _, id := range ids {
		var others []string
		for _, p := range ids {
			if p != id {
				others = append(others, p)
			}
		}
		node, err := raft.NewNode(id, others, raft.NewHTTPTransport(peers), raft.NewMemoryStorage(), fastConfig())
		if err != nil {
			t.Fatal(err)
		}
		store := NewStore(node, 2*time.Second)
		srv := &http.Server{Handler: NewServer(node, store, peers).Handler()}
		go func(l net.Listener) { _ = srv.Serve(l) }(listeners[id])
		node.Run()
		t.Cleanup(func() { srv.Close(); node.Stop(); store.Close() })
	}

	// Write to every node: followers forward to the leader.
	client := &http.Client{Timeout: 3 * time.Second}
	request := func(method, url, body string) (int, string) {
		deadline := time.Now().Add(5 * time.Second)
		for {
			req, _ := http.NewRequest(method, url, strings.NewReader(body))
			resp, err := client.Do(req)
			if err == nil {
				b, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusServiceUnavailable {
					return resp.StatusCode, string(b)
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s %s kept failing", method, url)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	for i, id := range ids {
		code, _ := request(http.MethodPut, fmt.Sprintf("%s/kv/user-%d", peers[id], i), fmt.Sprintf("value-%d", i))
		if code != http.StatusOK {
			t.Fatalf("PUT via %s: status %d", id, code)
		}
	}
	for i := range ids {
		for _, id := range ids {
			code, body := request(http.MethodGet, fmt.Sprintf("%s/kv/user-%d", peers[id], i), "")
			if code != http.StatusOK || !strings.Contains(body, fmt.Sprintf("value-%d", i)) {
				t.Fatalf("GET user-%d via %s: %d %s", i, id, code, body)
			}
		}
	}
	if code, _ := request(http.MethodGet, peers["n1"]+"/kv/missing", ""); code != http.StatusNotFound {
		t.Fatalf("missing key: want 404, got %d", code)
	}
	// The dashboard and its cluster view work from any node.
	if code, body := request(http.MethodGet, peers["n2"]+"/", ""); code != http.StatusOK || !strings.Contains(body, "RaftKV cluster") {
		t.Fatalf("dashboard: %d", code)
	}
	code, body := request(http.MethodGet, peers["n3"]+"/cluster", "")
	if code != http.StatusOK || strings.Count(body, `"up":true`) != 3 || !strings.Contains(body, "user-2") {
		t.Fatalf("cluster view: %d %s", code, body)
	}
}
