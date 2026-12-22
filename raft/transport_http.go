package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// HTTPTransport sends RPCs as JSON over HTTP. peers maps node ID to base URL.
type HTTPTransport struct {
	peers  map[string]string
	client *http.Client
}

func NewHTTPTransport(peers map[string]string) *HTTPTransport {
	return &HTTPTransport{peers: peers, client: &http.Client{Timeout: 2 * time.Second}}
}

func (t *HTTPTransport) call(ctx context.Context, peer, path string, in, out any) error {
	base, ok := t.peers[peer]
	if !ok {
		return fmt.Errorf("unknown peer %q", peer)
	}
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s%s: %s", base, path, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (t *HTTPTransport) RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error) {
	var reply RequestVoteReply
	return reply, t.call(ctx, peer, "/raft/vote", args, &reply)
}

func (t *HTTPTransport) AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	var reply AppendEntriesReply
	return reply, t.call(ctx, peer, "/raft/append", args, &reply)
}

// RegisterHandlers mounts the RPC endpoints a peer's HTTPTransport calls.
func RegisterHandlers(mux *http.ServeMux, n *Node) {
	mux.HandleFunc("POST /raft/vote", func(w http.ResponseWriter, r *http.Request) {
		var args RequestVoteArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, n.HandleRequestVote(args))
	})
	mux.HandleFunc("POST /raft/append", func(w http.ResponseWriter, r *http.Request) {
		var args AppendEntriesArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, n.HandleAppendEntries(args))
	})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
