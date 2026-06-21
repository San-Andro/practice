package manager

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

type Server struct {
	offsets       *OffsetRegistry
	logsDirectory string
	router        *http.ServeMux
}

func NewServer(offsets *OffsetRegistry, storageDir string) *Server {
	srv := &Server{
		offsets:       offsets,
		logsDirectory: filepath.Join(storageDir, "topics"),
		router:        http.NewServeMux(),
	}
	srv.registerRoutes()
	return srv
}

func (srv *Server) registerRoutes() {
	srv.router.HandleFunc("GET /health", srv.onHealth)
	srv.router.HandleFunc("POST /offset/get", srv.onOffsetGet)
	srv.router.HandleFunc("POST /offset/commit", srv.onOffsetCommit)
	srv.router.HandleFunc("GET /status", srv.onStatus)
}

func (srv *Server) Handler() http.Handler {
	return srv.router
}

func (srv *Server) onHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

type assignOffsetRequest struct {
	Topic string `json:"topic"`
	Group string `json:"group"`
}

type assignOffsetResponse struct {
	Topic     string `json:"topic"`
	Group     string `json:"group"`
	Offset    int    `json:"offset"`
	Committed int    `json:"committed"`
}

func (srv *Server) onOffsetGet(w http.ResponseWriter, r *http.Request) {
	var req assignOffsetRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json body", http.StatusBadRequest)
		return
	}
	if req.Topic == "" || req.Group == "" {
		http.Error(w, "topic and group are required", http.StatusBadRequest)
		return
	}

	offset, err := srv.offsets.AllocateOffset(req.Topic, req.Group)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to get offset: %v", err), http.StatusInternalServerError)
		return
	}

	resp := assignOffsetResponse{
		Topic:     req.Topic,
		Group:     req.Group,
		Offset:    offset,
		Committed: srv.offsets.AckedOffset(req.Topic, req.Group),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
	}
}

type commitOffsetRequest struct {
	Topic  string `json:"topic"`
	Group  string `json:"group"`
	Offset int    `json:"offset"`
}

type commitOffsetResponse struct {
	Topic     string `json:"topic"`
	Group     string `json:"group"`
	Offset    int    `json:"offset"`
	Committed int    `json:"committed"`
}

func (srv *Server) onOffsetCommit(w http.ResponseWriter, r *http.Request) {
	var req commitOffsetRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json body", http.StatusBadRequest)
		return
	}
	if req.Topic == "" || req.Group == "" {
		http.Error(w, "topic and group are required", http.StatusBadRequest)
		return
	}
	if req.Offset < 0 {
		http.Error(w, "offset must be non-negative", http.StatusBadRequest)
		return
	}

	if err := srv.offsets.MarkAcknowledged(req.Topic, req.Group, req.Offset); err != nil {
		http.Error(w, fmt.Sprintf("failed to commit offset: %v", err), http.StatusInternalServerError)
		return
	}

	resp := commitOffsetResponse{
		Topic:     req.Topic,
		Group:     req.Group,
		Offset:    req.Offset,
		Committed: srv.offsets.AckedOffset(req.Topic, req.Group),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
	}
}

type topicOverview struct {
	Topic        string          `json:"topic"`
	MessageCount int             `json:"message_count"`
	Groups       []groupOverview `json:"groups"`
}

type groupOverview struct {
	Group     string `json:"group"`
	Committed int    `json:"committed"`
	Cursor    int    `json:"cursor"`
	Lag       int    `json:"lag"`
}

type statusResponse struct {
	Topics []topicOverview `json:"topics"`
}

func (srv *Server) onStatus(w http.ResponseWriter, _ *http.Request) {
	offsets := srv.offsets.Snapshot()
	topicCounts, err := srv.scanTopicSizes()
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to read topics: %v", err), http.StatusInternalServerError)
		return
	}

	topicSet := make(map[string]struct{})
	for topic := range offsets {
		topicSet[topic] = struct{}{}
	}
	for topic := range topicCounts {
		topicSet[topic] = struct{}{}
	}

	var topics []topicOverview
	for topic := range topicSet {
		count := topicCounts[topic]
		var groups []groupOverview
		for group, pos := range offsets[topic] {
			lag := count - pos.AckedUpTo
			if lag < 0 {
				lag = 0
			}
			groups = append(groups, groupOverview{
				Group:     group,
				Committed: pos.AckedUpTo,
				Cursor:    pos.NextAssign,
				Lag:       lag,
			})
		}
		topics = append(topics, topicOverview{
			Topic:        topic,
			MessageCount: count,
			Groups:       groups,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(statusResponse{Topics: topics}); err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
	}
}

func (srv *Server) scanTopicSizes() (map[string]int, error) {
	result := make(map[string]int)

	entries, err := os.ReadDir(srv.logsDirectory)
	if err != nil {
		if os.IsNotExist(err) {
			return result, nil
		}
		return nil, err
	}

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		topic := strings.TrimSuffix(entry.Name(), ".log")
		count, err := lineCountInFile(filepath.Join(srv.logsDirectory, entry.Name()))
		if err != nil {
			return nil, err
		}
		result[topic] = count
	}
	return result, nil
}

func lineCountInFile(path string) (int, error) {
	handle, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer handle.Close()

	total := 0
	scanner := bufio.NewScanner(handle)
	for scanner.Scan() {
		total++
	}
	return total, scanner.Err()
}
