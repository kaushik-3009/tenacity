package worker

import (
	"container/list"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// DefaultStickyCacheSize is the number of workflow executions a worker
// keeps in memory between workflow tasks (ADR-0023).
const DefaultStickyCacheSize = 1000

// stickyCache is an LRU of live executions by run ID. An execution is
// taken out while a task uses it and put back after the task completed, so
// no two goroutines ever touch one execution.
type stickyCache struct {
	mu    sync.Mutex
	max   int
	ll    *list.List // front = most recently used
	items map[string]*list.Element
}

type stickyItem struct {
	runID string
	x     *workflow.Execution
}

func newStickyCache(max int) *stickyCache {
	return &stickyCache{max: max, ll: list.New(), items: map[string]*list.Element{}}
}

// take removes and returns the run's execution, or nil.
func (c *stickyCache) take(runID string) *workflow.Execution {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[runID]
	if !ok {
		return nil
	}
	c.ll.Remove(el)
	delete(c.items, runID)
	return el.Value.(*stickyItem).x
}

// put caches x for runID, closing whatever it replaces or evicts.
func (c *stickyCache) put(runID string, x *workflow.Execution) {
	var evicted []*workflow.Execution
	c.mu.Lock()
	if el, ok := c.items[runID]; ok {
		evicted = append(evicted, el.Value.(*stickyItem).x)
		c.ll.Remove(el)
	}
	c.items[runID] = c.ll.PushFront(&stickyItem{runID: runID, x: x})
	for c.ll.Len() > c.max {
		el := c.ll.Back()
		it := el.Value.(*stickyItem)
		c.ll.Remove(el)
		delete(c.items, it.runID)
		evicted = append(evicted, it.x)
	}
	c.mu.Unlock()
	for _, x := range evicted {
		x.Close()
	}
}

func (c *stickyCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}

// closeAll empties the cache (worker shutdown).
func (c *stickyCache) closeAll() {
	c.mu.Lock()
	var xs []*workflow.Execution
	for _, el := range c.items {
		xs = append(xs, el.Value.(*stickyItem).x)
	}
	c.items = map[string]*list.Element{}
	c.ll.Init()
	c.mu.Unlock()
	for _, x := range xs {
		x.Close()
	}
}

// StickyStats counts how workflow tasks were executed.
type StickyStats struct {
	Hits    int64 // continued a cached execution from a history tail
	Replays int64 // replayed from the full history
	Stale   int64 // had a cached execution that did not fit the history
	Fetches int64 // got a tail without the execution and fetched the full history
	Cached  int   // executions currently cached
	// Exec is the total time spent turning workflow tasks into commands
	// (continue or replay, including any full-history fetch).
	Exec time.Duration
}

type stickyCounters struct {
	hits, replays, stale, fetches, execNanos atomic.Int64
}
