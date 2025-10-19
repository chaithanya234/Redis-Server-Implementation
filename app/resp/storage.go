package resp

import (
	"sync"
	"time"
)

type StorageItem struct {
    Value     interface{}
    ExpiresAt time.Time
}
type Storage struct {
    Data          map[string]*StorageItem
    mu           sync.RWMutex
    InTransaction bool  
}

func (s *Storage) StartTransaction() {
    s.mu.Lock()
    defer s.mu.Unlock()
    s.InTransaction = true
}

func (s *Storage) EndTransaction() {
    s.mu.Lock()
    defer s.mu.Unlock()
    s.InTransaction = false
}

func (s *Storage) IsInTransaction() bool {
    s.mu.RLock()
    defer s.mu.RUnlock()
    return s.InTransaction
}


func NewStorage() *Storage {
    return &Storage{
        Data: make(map[string]*StorageItem),
    }
}


func (s *Storage) Set(key, value string) {
    s.mu.Lock()
    defer s.mu.Unlock()
    
    s.Data[key] = &StorageItem{
        Value:     value,
        ExpiresAt: time.Time{}, // Zero value = no expiration
    }
}
 
func (s *Storage) SetWithExpiration(key, value string, duration time.Duration) {
    s.mu.Lock()
    defer s.mu.Unlock()
    
    expiresAt := time.Now().Add(duration)
    s.Data[key] = &StorageItem{
        Value:     value,
        ExpiresAt: expiresAt,
    }
}

func (s *Storage) Get(key string) (interface{}, bool) {
    s.mu.Lock()
    defer s.mu.Unlock()
    
    item, exists := s.Data[key]
    if !exists {
        return "", false
    }
    
    // Check if expired (skip check if ExpiresAt is zero)
    if !item.ExpiresAt.IsZero() && time.Now().After(item.ExpiresAt) {
        delete(s.Data, key) // Remove expired key
        return "", false
    }
    
    return item.Value, true
}

func (s *Storage) Unset(key string) bool {
    s.mu.Lock()
    defer s.mu.Unlock()
    
    _, exists := s.Data[key]
    if exists {
        delete(s.Data, key)
    }
    return exists
}
