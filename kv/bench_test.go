package kv

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/naveen64221/raftkv/raft"
)

// Benchmarks use the in-memory network and storage, so they measure the
// algorithm and its locking, not disk fsync or real network latency.

func benchLeader(b *testing.B, size int) *Store {
	b.Helper()
	c := newMemCluster(&testing.T{}, size)
	b.Cleanup(func() {
		for id, n := range c.nodes {
			n.Stop()
			c.stores[id].Close()
		}
	})
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for id, n := range c.nodes {
			if n.Status().State == "leader" {
				if err := c.stores[id].Put("warmup", "1"); err == nil {
					return c.stores[id]
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	b.Fatal("no leader")
	return nil
}

func BenchmarkPutSequential3Nodes(b *testing.B) {
	s := benchLeader(b, 3)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := s.Put(fmt.Sprintf("k%d", i), "v"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPutParallel3Nodes(b *testing.B) {
	s := benchLeader(b, 3)
	var n atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := s.Put(fmt.Sprintf("k%d", n.Add(1)), "v"); err != nil && err != raft.ErrNotLeader {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkPutDurable3Nodes uses FileStorage, so every write is fsynced on a
// majority before it is acknowledged. This is the realistic number.
func BenchmarkPutDurable3Nodes(b *testing.B) {
	net := raft.NewMemNetwork()
	ids := []string{"n1", "n2", "n3"}
	stores := map[string]*Store{}
	nodes := map[string]*raft.Node{}
	for _, id := range ids {
		var peers []string
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		fs, err := raft.NewFileStorage(b.TempDir())
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { fs.Close() }) // registered first, so it runs after the nodes stop
		n, err := raft.NewNode(id, peers, net.Transport(id), fs, fastConfig())
		if err != nil {
			b.Fatal(err)
		}
		net.Register(n)
		n.Run()
		nodes[id], stores[id] = n, NewStore(n, 5*time.Second)
	}
	b.Cleanup(func() {
		for id, n := range nodes {
			n.Stop()
			stores[id].Close()
		}
	})
	var leader *Store
	for leader == nil {
		for id, n := range nodes {
			if n.Status().State == "leader" && stores[id].Put("warmup", "1") == nil {
				leader = stores[id]
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	var n atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := leader.Put(fmt.Sprintf("k%d", n.Add(1)), "v"); err != nil {
				b.Fatal(err)
			}
		}
	})
}
