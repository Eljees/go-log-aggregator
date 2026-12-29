package ingest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"

	"github.com/getSafiq/go-log-aggregator/internal/model"
)

// TCPServer ingests newline-delimited JSON (NDJSON) or plain-text log lines over TCP.
type TCPServer struct {
	addr   string
	pool   *WorkerPool
	logger *slog.Logger
	ln     net.Listener
	wg     sync.WaitGroup
}

// NewTCPServer creates a TCP ingestion listener bound to addr.
func NewTCPServer(addr string, pool *WorkerPool, logger *slog.Logger) *TCPServer {
	if logger == nil {
		logger = slog.Default()
	}
	return &TCPServer{addr: addr, pool: pool, logger: logger}
}

// Start binds the TCP port and begins accepting connections until ctx is canceled.
func (s *TCPServer) Start(ctx context.Context) (string, error) {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return "", err
	}
	s.ln = ln

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
					return
				}
				s.logger.Warn("tcp accept error", "error", err)
				continue
			}
			s.wg.Add(1)
			go s.handleConn(conn)
		}
	}()

	return ln.Addr().String(), nil
}

// Wait blocks until the listener and all active client connections finish.
func (s *TCPServer) Wait() {
	s.wg.Wait()
}

func (s *TCPServer) handleConn(conn net.Conn) {
	defer s.wg.Done()
	defer conn.Close()

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var entry model.LogEntry
		if strings.HasPrefix(line, "{") {
			if err := json.Unmarshal([]byte(line), &entry); err != nil {
				entry = model.LogEntry{Level: "info", Service: "tcp", Message: line}
			}
		} else {
			entry = model.LogEntry{Level: "info", Service: "tcp", Message: line}
		}
		s.pool.Submit(entry)
	}
}
