package kv

import (
	"context"
	_ "embed"
	"encoding/json"
	"net/http"
	"sort"
	"sync"
	"time"
)

//go:embed ui.html
var dashboardHTML []byte

type nodeView struct {
	ID     string          `json:"id"`
	URL    string          `json:"url"`
	Up     bool            `json:"up"`
	Status json.RawMessage `json:"status,omitempty"`
}

// handleCluster asks every node for its /status, so the dashboard can show
// the whole cluster from any one node (and keep working when others die).
func (s *Server) handleCluster(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 700*time.Millisecond)
	defer cancel()
	views := make([]nodeView, 0, len(s.peers))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for id, url := range s.peers {
		wg.Add(1)
		go func(id, url string) {
			defer wg.Done()
			v := nodeView{ID: id, URL: url}
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url+"/status", nil)
			if resp, err := s.client.Do(req); err == nil {
				var raw json.RawMessage
				if json.NewDecoder(resp.Body).Decode(&raw) == nil && resp.StatusCode == http.StatusOK {
					v.Up, v.Status = true, raw
				}
				resp.Body.Close()
			}
			mu.Lock()
			views = append(views, v)
			mu.Unlock()
		}(id, url)
	}
	wg.Wait()
	sort.Slice(views, func(i, j int) bool { return views[i].ID < views[j].ID })
	writeJSON(w, http.StatusOK, map[string]any{"served_by": s.node.ID(), "nodes": views, "data": s.store.Snapshot()})
}
