package broker

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
)

type Server struct {
	logStore *TopicLogStore
	router   *http.ServeMux
}

func NewServer(logStore *TopicLogStore) *Server {
	srv := &Server{
		logStore: logStore,
		router:   http.NewServeMux(),
	}
	srv.registerRoutes()
	return srv
}

func (srv *Server) registerRoutes() {
	srv.router.HandleFunc("GET /health", srv.onHealth)
	srv.router.HandleFunc("POST /publish", srv.onPublish)
	srv.router.HandleFunc("GET /consume", srv.onConsume)
	srv.router.HandleFunc("POST /ack", srv.onAck)
}

func (srv *Server) Handler() http.Handler {
	return srv.router
}

func (srv *Server) onHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (srv *Server) onPublish(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	if topic == "" {
		http.Error(w, "topic query parameter is required", http.StatusBadRequest)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	payload := string(body)
	if err := srv.logStore.WriteMessage(topic, payload); err != nil {
		http.Error(w, fmt.Sprintf("failed to publish: %v", err), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

type readBatchDTO struct {
	Topic      string   `json:"topic"`
	Offset     int      `json:"offset"`
	Limit      int      `json:"limit"`
	Messages   []string `json:"messages"`
	NextOffset int      `json:"next_offset"`
}

func (srv *Server) onConsume(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	if topic == "" {
		http.Error(w, "topic query parameter is required", http.StatusBadRequest)
		return
	}

	offset, err := parseUintLikeInt(r.URL.Query().Get("offset"), 0)
	if err != nil {
		http.Error(w, "invalid offset", http.StatusBadRequest)
		return
	}

	limit, err := parsePositiveIntParam(r.URL.Query().Get("limit"), 10)
	if err != nil {
		http.Error(w, "invalid limit", http.StatusBadRequest)
		return
	}

	batch, err := srv.logStore.ReadMessages(topic, offset, limit)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to consume: %v", err), http.StatusInternalServerError)
		return
	}

	resp := readBatchDTO{
		Topic:      topic,
		Offset:     offset,
		Limit:      limit,
		Messages:   batch,
		NextOffset: offset + len(batch),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
	}
}

type ackPayload struct {
	Topic  string `json:"topic"`
	Offset int    `json:"offset"`
}

func (srv *Server) onAck(w http.ResponseWriter, r *http.Request) {
	var payload ackPayload
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "invalid json body", http.StatusBadRequest)
		return
	}
	if payload.Topic == "" {
		http.Error(w, "topic is required", http.StatusBadRequest)
		return
	}
	if payload.Offset < 0 {
		http.Error(w, "offset must be non-negative", http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"acknowledged": true,
		"topic":        payload.Topic,
		"offset":       payload.Offset,
	})
}

func parseUintLikeInt(raw string, fallback int) (int, error) {
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 0 {
		return 0, fmt.Errorf("invalid value")
	}
	return value, nil
}

func parsePositiveIntParam(raw string, fallback int) (int, error) {
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("invalid value")
	}
	return value, nil
}
