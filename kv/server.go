package kv

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/naveen64221/raftkv/raft"
)

const forwardedHeader = "X-Raftkv-Forwarded"

// Server is the HTTP API. Any node accepts requests; followers forward them to
// the leader, so clients do not need to know who leads.
type Server struct {
	node   *raft.Node
	store  *Store
	peers  map[string]string // node ID -> base URL, including this node
	client *http.Client
}

func NewServer(node *raft.Node, store *Store, peers map[string]string) *Server {
	return &Server{node: node, store: store, peers: peers, client: &http.Client{}}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	raft.RegisterHandlers(mux, s.node)
	mux.HandleFunc("GET /kv/{key}", s.handleKV)
	mux.HandleFunc("PUT /kv/{key}", s.handleKV)
	mux.HandleFunc("DELETE /kv/{key}", s.handleKV)
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		st := s.node.Status()
		writeJSON(w, http.StatusOK, map[string]any{"raft": st, "keys": len(s.store.Snapshot())})
	})
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(dashboardHTML)
	})
	mux.HandleFunc("GET /cluster", s.handleCluster)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	var (
		value string
		err   error
	)
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	switch r.Method {
	case http.MethodGet:
		value, err = s.store.Get(key)
	case http.MethodPut:
		err = s.store.Put(key, string(body))
		value = string(body)
	case http.MethodDelete:
		err = s.store.Delete(key)
	}

	switch {
	case err == nil:
		w.Header().Set("X-Raftkv-Node", s.node.ID())
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"key": key, "value": value})
	case errors.Is(err, ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found", "key": key})
	case errors.Is(err, raft.ErrNotLeader):
		s.forward(w, r, body)
	default: // timeout, lost leadership
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	}
}

// forward sends the request to the leader once. A forwarded request that lands
// on a non-leader (an election is happening) gets 503 so the client retries.
func (s *Server) forward(w http.ResponseWriter, r *http.Request, body []byte) {
	leader := s.node.Status().Leader
	target, ok := s.peers[leader]
	if r.Header.Get(forwardedHeader) != "" || !ok || leader == s.node.ID() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "no leader yet, retry"})
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, target+r.URL.Path, bytes.NewReader(body))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	req.Header.Set(forwardedHeader, s.node.ID())
	resp, err := s.client.Do(req)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "leader unreachable, retry"})
		return
	}
	defer resp.Body.Close()
	for _, h := range []string{"Content-Type", "X-Raftkv-Node"} {
		if v := resp.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
