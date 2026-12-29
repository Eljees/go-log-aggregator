package ingest

import (
	"sync"
	"sync/atomic"

	"github.com/getSafiq/go-log-aggregator/internal/index"
	"github.com/getSafiq/go-log-aggregator/internal/model"
)

// PoolStats reports worker-pool throughput and backpressure metrics.
type PoolStats struct {
	Workers  int    `json:"workers"`
	QueueCap int    `json:"queue_capacity"`
	QueueLen int    `json:"queue_length"`
	Ingested uint64 `json:"ingested_total"`
	Dropped  uint64 `json:"dropped_total"`
}

// WorkerPool decouples high-throughput TCP/HTTP ingest from inverted index writes.
type WorkerPool struct {
	idx      *index.InvertedIndex
	queue    chan model.LogEntry
	workers  int
	wg       sync.WaitGroup
	stopOnce sync.Once
	ingested atomic.Uint64
	dropped  atomic.Uint64
}

// NewWorkerPool launches workers goroutines draining into idx.
func NewWorkerPool(idx *index.InvertedIndex, workers, queueSize int) *WorkerPool {
	if workers <= 0 {
		workers = 4
	}
	if queueSize <= 0 {
		queueSize = 4096
	}
	p := &WorkerPool{
		idx:     idx,
		queue:   make(chan model.LogEntry, queueSize),
		workers: workers,
	}
	for i := 0; i < workers; i++ {
		p.wg.Add(1)
		go p.runWorker()
	}
	return p
}

func (p *WorkerPool) runWorker() {
	defer p.wg.Done()
	for entry := range p.queue {
		p.idx.Add(entry)
		p.ingested.Add(1)
	}
}

// Submit enqueues an entry without blocking indefinitely; returns false if the queue is full.
func (p *WorkerPool) Submit(entry model.LogEntry) bool {
	select {
	case p.queue <- entry:
		return true
	default:
		p.dropped.Add(1)
		return false
	}
}

// Stop closes the queue and waits for all buffered entries to be indexed.
func (p *WorkerPool) Stop() {
	p.stopOnce.Do(func() {
		close(p.queue)
		p.wg.Wait()
	})
}

// Stats returns current worker pool metrics.
func (p *WorkerPool) Stats() PoolStats {
	return PoolStats{
		Workers:  p.workers,
		QueueCap: cap(p.queue),
		QueueLen: len(p.queue),
		Ingested: p.ingested.Load(),
		Dropped:  p.dropped.Load(),
	}
}
