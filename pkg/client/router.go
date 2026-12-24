package client

import (
	"sync"
	"time"
)

// routeCache maintains bounded, term-aware diagnostic routing hints over the static
// configured allowlist. A cached leader hint is never proof of leadership or commit.
type routeCache struct {
	mu          sync.Mutex
	allowed     []string
	nodeToURL   map[string]string
	urlToNode   map[string]string
	preferred   string
	highestTerm uint64
	cursor      int
	cooldown    map[string]time.Time
}

func newRouteCache(endpoints []string, epToNode map[string]string) *routeCache {
	allowed := append([]string(nil), endpoints...)
	nodeToURL := make(map[string]string, len(epToNode))
	urlToNode := make(map[string]string, len(epToNode))
	for _, ep := range allowed {
		if nid, ok := epToNode[ep]; ok && nid != "" {
			nodeToURL[nid] = ep
			urlToNode[ep] = nid
		}
	}
	return &routeCache{
		allowed:   allowed,
		nodeToURL: nodeToURL,
		urlToNode: urlToNode,
		cooldown:  make(map[string]time.Time, len(allowed)),
	}
}

// observeHint updates the preferred configured endpoint if nodeID belongs to the
// allowlist and term >= highestTerm. Unknown hints are silently ignored so the
// allowlist can never expand.
func (r *routeCache) observeHint(nodeID string, term uint64) {
	if nodeID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	url, ok := r.nodeToURL[nodeID]
	if !ok {
		return
	}
	if term >= r.highestTerm {
		r.highestTerm = term
		r.preferred = url
	}
}

func (r *routeCache) observeSuccess(endpoint string, term uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.urlToNode[endpoint]; !ok {
		return
	}
	delete(r.cooldown, endpoint)
	if term >= r.highestTerm {
		r.highestTerm = term
		r.preferred = endpoint
	}
}

func (r *routeCache) markCooldown(endpoint string, until time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if endpoint == r.preferred {
		r.preferred = ""
	}
	r.cooldown[endpoint] = until
}

// pick returns the next configured endpoint, preferring the cached hint if not in
// cooldown, then rotating fairly across non-cooled endpoints, and finally revisiting
// cooled endpoints if all are in cooldown (e.g. sole reachable leader).
func (r *routeCache) pick(now time.Time, avoid string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.allowed) == 0 {
		return ""
	}
	if r.preferred != "" && r.preferred != avoid {
		if until, ok := r.cooldown[r.preferred]; !ok || !now.Before(until) {
			return r.preferred
		}
	}
	n := len(r.allowed)
	for i := 0; i < n; i++ {
		cand := r.allowed[(r.cursor+i)%n]
		if cand == avoid && n > 1 {
			continue
		}
		if until, ok := r.cooldown[cand]; !ok || !now.Before(until) {
			r.cursor = (r.cursor + i + 1) % n
			return cand
		}
	}
	// All candidates cooled down: rotate fairly so a sole reachable leader is revisited.
	cand := r.allowed[r.cursor%n]
	r.cursor = (r.cursor + 1) % n
	return cand
}

func (r *routeCache) resolveNode(nodeID string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	u, ok := r.nodeToURL[nodeID]
	return u, ok
}
