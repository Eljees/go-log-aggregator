package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/getSafiq/go-log-aggregator/internal/index"
	"github.com/getSafiq/go-log-aggregator/internal/ingest"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	httpAddr := envOr("LOG_HTTP_ADDR", ":8080")
	tcpAddr := envOr("LOG_TCP_ADDR", ":9000")
	workers := envInt("LOG_WORKERS", 4)
	queueSize := envInt("LOG_QUEUE_SIZE", 8192)
	maxEntries := envInt("LOG_MAX_ENTRIES", 100000)

	idx := index.NewInvertedIndex(maxEntries)
	pool := ingest.NewWorkerPool(idx, workers, queueSize)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	tcpSrv := ingest.NewTCPServer(tcpAddr, pool, logger)
	boundTCP, err := tcpSrv.Start(ctx)
	if err != nil {
		logger.Error("failed to start TCP ingest listener", "addr", tcpAddr, "error", err)
		os.Exit(1)
	}
	logger.Info("TCP log ingest listening", "addr", boundTCP)

	httpSrv := &http.Server{
		Addr:         httpAddr,
		Handler:      ingest.NewHTTPRouter(idx, pool),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		logger.Info("HTTP log API listening", "addr", httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server error", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down log aggregator")

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
	tcpSrv.Wait()
	pool.Stop()
	logger.Info("log aggregator drained and stopped cleanly")
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}
