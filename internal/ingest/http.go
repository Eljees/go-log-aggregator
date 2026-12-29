package ingest

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/getSafiq/go-log-aggregator/internal/index"
	"github.com/getSafiq/go-log-aggregator/internal/model"
	"github.com/getSafiq/go-log-aggregator/internal/query"
)

// NewHTTPRouter builds the HTTP ingest, search, and stats router.
func NewHTTPRouter(idx *index.InvertedIndex, pool *WorkerPool) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("POST /api/v1/logs", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read body"})
			return
		}
		trimmed := bytes.TrimSpace(body)
		if len(trimmed) == 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "empty payload"})
			return
		}

		var entries []model.LogEntry
		switch trimmed[0] {
		case '[':
			if err := json.Unmarshal(trimmed, &entries); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON array"})
				return
			}
		default:
			scanner := bufio.NewScanner(bytes.NewReader(trimmed))
			for scanner.Scan() {
				line := strings.TrimSpace(scanner.Text())
				if line == "" {
					continue
				}
				var e model.LogEntry
				if err := json.Unmarshal([]byte(line), &e); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON log object"})
					return
				}
				entries = append(entries, e)
			}
		}

		accepted, dropped := 0, 0
		for _, e := range entries {
			if pool.Submit(e) {
				accepted++
			} else {
				dropped++
			}
		}
		status := http.StatusAccepted
		if accepted == 0 && dropped > 0 {
			status = http.StatusTooManyRequests
		}
		writeJSON(w, status, map[string]int{"accepted": accepted, "dropped": dropped})
	})

	mux.HandleFunc("GET /api/v1/search", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		expr, err := query.Parse(q)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		opts := index.SearchOptions{Limit: 50}
		if lim := r.URL.Query().Get("limit"); lim != "" {
			if n, err := strconv.Atoi(lim); err == nil && n > 0 && n <= 500 {
				opts.Limit = n
			}
		}
		if from := r.URL.Query().Get("from"); from != "" {
			if t, err := time.Parse(time.RFC3339, from); err == nil {
				opts.From = t
			}
		}
		if to := r.URL.Query().Get("to"); to != "" {
			if t, err := time.Parse(time.RFC3339, to); err == nil {
				opts.To = t
			}
		}
		res := idx.Search(expr, opts)
		writeJSON(w, http.StatusOK, res)
	})

	mux.HandleFunc("GET /api/v1/stats", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"index": idx.Stats(),
			"pool":  pool.Stats(),
		})
	})

	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
