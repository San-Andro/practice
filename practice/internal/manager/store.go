package manager

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

type ConsumerPosition struct {
	AckedUpTo  int `json:"committed"`
	NextAssign int `json:"cursor"`
}

type OffsetRegistry struct {
	persistPath string
	lock        sync.RWMutex
	registry    map[string]map[string]*ConsumerPosition
}

func NewOffsetRegistry(storageDir string) (*OffsetRegistry, error) {
	if err := os.MkdirAll(storageDir, 0o755); err != nil {
		return nil, fmt.Errorf("create storage dir: %w", err)
	}

	reg := &OffsetRegistry{
		persistPath: filepath.Join(storageDir, "offsets.json"),
		registry:    make(map[string]map[string]*ConsumerPosition),
	}
	if err := reg.restoreFromDisk(); err != nil {
		return nil, err
	}
	return reg, nil
}

func (reg *OffsetRegistry) restoreFromDisk() error {
	reg.lock.Lock()
	defer reg.lock.Unlock()

	raw, err := os.ReadFile(reg.persistPath)
	if err != nil {
		if os.IsNotExist(err) {
			reg.registry = make(map[string]map[string]*ConsumerPosition)
			return reg.flushToDisk()
		}
		return fmt.Errorf("read offsets file: %w", err)
	}

	if len(raw) == 0 {
		reg.registry = make(map[string]map[string]*ConsumerPosition)
		return nil
	}

	if err := json.Unmarshal(raw, &reg.registry); err != nil {
		return fmt.Errorf("parse offsets file: %w", err)
	}
	return nil
}

func (reg *OffsetRegistry) flushToDisk() error {
	raw, err := json.MarshalIndent(reg.registry, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal offsets: %w", err)
	}

	tmpPath := reg.persistPath + ".tmp"
	if err := os.WriteFile(tmpPath, raw, 0o644); err != nil {
		return fmt.Errorf("write temp offsets: %w", err)
	}
	if err := os.Rename(tmpPath, reg.persistPath); err != nil {
		return fmt.Errorf("rename offsets file: %w", err)
	}
	return nil
}

func (reg *OffsetRegistry) getOrCreateGroup(topic, group string) *ConsumerPosition {
	if _, ok := reg.registry[topic]; !ok {
		reg.registry[topic] = make(map[string]*ConsumerPosition)
	}
	if _, ok := reg.registry[topic][group]; !ok {
		reg.registry[topic][group] = &ConsumerPosition{AckedUpTo: 0, NextAssign: 0}
	}
	return reg.registry[topic][group]
}

func (reg *OffsetRegistry) AllocateOffset(topic, group string) (int, error) {
	reg.lock.Lock()
	defer reg.lock.Unlock()

	pos := reg.getOrCreateGroup(topic, group)
	assigned := pos.NextAssign
	pos.NextAssign++

	if err := reg.flushToDisk(); err != nil {
		return 0, err
	}
	return assigned, nil
}

func (reg *OffsetRegistry) MarkAcknowledged(topic, group string, offset int) error {
	if offset < 0 {
		return fmt.Errorf("offset must be non-negative")
	}

	reg.lock.Lock()
	defer reg.lock.Unlock()

	pos := reg.getOrCreateGroup(topic, group)
	if offset > pos.AckedUpTo {
		pos.AckedUpTo = offset
	}
	return reg.flushToDisk()
}

func (reg *OffsetRegistry) Snapshot() map[string]map[string]ConsumerPosition {
	reg.lock.RLock()
	defer reg.lock.RUnlock()

	out := make(map[string]map[string]ConsumerPosition, len(reg.registry))
	for topic, groups := range reg.registry {
		out[topic] = make(map[string]ConsumerPosition, len(groups))
		for group, pos := range groups {
			out[topic][group] = ConsumerPosition{
				AckedUpTo:  pos.AckedUpTo,
				NextAssign: pos.NextAssign,
			}
		}
	}
	return out
}

func (reg *OffsetRegistry) AckedOffset(topic, group string) int {
	reg.lock.RLock()
	defer reg.lock.RUnlock()

	if groups, ok := reg.registry[topic]; ok {
		if pos, ok := groups[group]; ok {
			return pos.AckedUpTo
		}
	}
	return 0
}
