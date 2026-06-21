package broker

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

type TopicLogStore struct {
	topicsRoot   string
	lock         sync.RWMutex
	openHandles  map[string]*os.File
}

func NewTopicLogStore(rootDir string) (*TopicLogStore, error) {
	topicsRoot := filepath.Join(rootDir, "topics")
	if err := os.MkdirAll(topicsRoot, 0o755); err != nil {
		return nil, fmt.Errorf("create topics dir: %w", err)
	}
	return &TopicLogStore{
		topicsRoot:  topicsRoot,
		openHandles: make(map[string]*os.File),
	}, nil
}

func sanitizeTopicName(name string) string {
	return strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, name)
}

func (st *TopicLogStore) logFilePath(topic string) string {
	return filepath.Join(st.topicsRoot, sanitizeTopicName(topic)+".log")
}

func (st *TopicLogStore) openTopicFile(topic string) (*os.File, error) {
	if handle, ok := st.openHandles[topic]; ok {
		return handle, nil
	}
	path := st.logFilePath(topic)
	handle, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open topic log: %w", err)
	}
	st.openHandles[topic] = handle
	return handle, nil
}

func (st *TopicLogStore) WriteMessage(topic, payload string) error {
	st.lock.Lock()
	defer st.lock.Unlock()

	handle, err := st.openTopicFile(topic)
	if err != nil {
		return err
	}

	encoded := strings.ReplaceAll(payload, "\n", "\\n")
	if _, err := fmt.Fprintf(handle, "%s\n", encoded); err != nil {
		return fmt.Errorf("append message: %w", err)
	}
	if err := handle.Sync(); err != nil {
		return fmt.Errorf("sync topic log: %w", err)
	}
	return nil
}

func (st *TopicLogStore) ReadMessages(topic string, offset, limit int) ([]string, error) {
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		limit = 1
	}

	st.lock.RLock()
	defer st.lock.RUnlock()

	path := st.logFilePath(topic)
	handle, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, fmt.Errorf("open topic log: %w", err)
	}
	defer handle.Close()

	scanner := bufio.NewScanner(handle)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	var batch []string
	currentIndex := 0
	for scanner.Scan() {
		if currentIndex >= offset {
			line := scanner.Text()
			batch = append(batch, strings.ReplaceAll(line, "\\n", "\n"))
			if len(batch) >= limit {
				break
			}
		}
		currentIndex++
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read topic log: %w", err)
	}
	return batch, nil
}

func (st *TopicLogStore) CountMessages(topic string) (int, error) {
	st.lock.RLock()
	defer st.lock.RUnlock()

	path := st.logFilePath(topic)
	handle, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("open topic log: %w", err)
	}
	defer handle.Close()

	total := 0
	scanner := bufio.NewScanner(handle)
	for scanner.Scan() {
		total++
	}
	if err := scanner.Err(); err != nil {
		return 0, fmt.Errorf("count messages: %w", err)
	}
	return total, nil
}

func (st *TopicLogStore) ListTopicNames() ([]string, error) {
	st.lock.RLock()
	defer st.lock.RUnlock()

	entries, err := os.ReadDir(st.topicsRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, fmt.Errorf("read topics dir: %w", err)
	}

	var names []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		names = append(names, strings.TrimSuffix(entry.Name(), ".log"))
	}
	return names, nil
}

func (st *TopicLogStore) Close() error {
	st.lock.Lock()
	defer st.lock.Unlock()

	var firstErr error
	for topic, handle := range st.openHandles {
		if err := handle.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(st.openHandles, topic)
	}
	return firstErr
}
