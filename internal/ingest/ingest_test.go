package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/getSafiq/go-log-aggregator/internal/index"
)

func TestHTTPAndTCPIngestAndSearch(t *testing.T) {
	idx := index.NewInvertedIndex(1000)
	pool := NewWorkerPool(idx, 4, 256)
	defer pool.Stop()

	// Start TCP ingest server on ephemeral port
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tcpSrv := NewTCPServer("127.0.0.1:0", pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	tcpAddr, err := tcpSrv.Start(ctx)
	if err != nil {
		t.Fatalf("TCPServer.Start: %v", err)
	}

	// Send NDJSON logs over TCP
	conn, err := net.Dial("tcp", tcpAddr)
	if err != nil {
		t.Fatalf("Dial TCP: %v", err)
	}
	_, _ = conn.Write([]byte(`{"level":"error","service":"payments","message":"database deadlock detected"}` + "\n"))
	_, _ = conn.Write([]byte(`{"level":"info","service":"payments","message":"order settled"}` + "\n"))
	_ = conn.Close()

	// Start HTTP server and send batch logs
	httpSrv := httptest.NewServer(NewHTTPRouter(idx, pool))
	defer httpSrv.Close()

	batch := `[{"level":"error","service":"auth","message":"token signature invalid"},{"level":"warn","service":"auth","message":"rate limit near threshold"}]`
	resp, err := http.Post(httpSrv.URL+"/api/v1/logs", "application/json", bytes.NewBufferString(batch))
	if err != nil {
		t.Fatalf("POST /api/v1/logs: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", resp.StatusCode)
	}

	// Wait briefly for worker pool to drain all 4 entries
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if idx.Stats().TotalEntries == 4 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if idx.Stats().TotalEntries != 4 {
		t.Fatalf("expected 4 indexed entries, got %d", idx.Stats().TotalEntries)
	}

	// Search via Query DSL
	q := url.QueryEscape("level:error AND (deadlock OR signature)")
	sResp, err := http.Get(httpSrv.URL + "/api/v1/search?q=" + q)
	if err != nil {
		t.Fatalf("GET /api/v1/search: %v", err)
	}
	defer sResp.Body.Close()
	var result index.SearchResult
	if err := json.NewDecoder(sResp.Body).Decode(&result); err != nil {
		t.Fatalf("decode search result: %v", err)
	}
	if result.Total != 2 {
		t.Fatalf("expected 2 matching error logs, got %d", result.Total)
	}
}
