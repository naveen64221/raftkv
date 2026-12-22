// Command raftkv runs one node of a RaftKV cluster.
//
//	raftkv -id n1 -listen :8001 -data ./data/n1 \
//	  -peers n1=http://localhost:8001,n2=http://localhost:8002,n3=http://localhost:8003
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/naveen64221/raftkv/kv"
	"github.com/naveen64221/raftkv/raft"
)

func main() {
	id := flag.String("id", "", "this node's ID, e.g. n1")
	listen := flag.String("listen", ":8001", "address to listen on")
	peersFlag := flag.String("peers", "", "all nodes, including this one: n1=http://host:8001,n2=...")
	dataDir := flag.String("data", "", "directory for Raft state (default ./data/<id>)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(*id, *listen, *peersFlag, *dataDir, logger); err != nil {
		logger.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func parsePeers(s string) (map[string]string, error) {
	peers := map[string]string{}
	for _, part := range strings.Split(s, ",") {
		id, url, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || id == "" || url == "" {
			return nil, fmt.Errorf("bad peer %q, want id=http://host:port", part)
		}
		peers[id] = strings.TrimRight(url, "/")
	}
	return peers, nil
}

func run(id, listen, peersFlag, dataDir string, logger *slog.Logger) error {
	peers, err := parsePeers(peersFlag)
	if err != nil {
		return err
	}
	if _, ok := peers[id]; !ok {
		return fmt.Errorf("-id %q must be one of -peers", id)
	}
	if dataDir == "" {
		dataDir = "data/" + id
	}
	storage, err := raft.NewFileStorage(dataDir)
	if err != nil {
		return err
	}
	var others []string
	for p := range peers {
		if p != id {
			others = append(others, p)
		}
	}
	cfg := raft.DefaultConfig()
	cfg.Logger = logger
	node, err := raft.NewNode(id, others, raft.NewHTTPTransport(peers), storage, cfg)
	if err != nil {
		return err
	}
	store := kv.NewStore(node, 3*time.Second)
	srv := &http.Server{Addr: listen, Handler: kv.NewServer(node, store, peers).Handler(),
		ReadHeaderTimeout: 5 * time.Second}

	node.Run()
	logger.Info("raftkv node started", "id", id, "listen", listen, "peers", len(others))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	err = srv.ListenAndServe()
	node.Stop()
	store.Close()
	_ = storage.Close()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
