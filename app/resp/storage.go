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

func (s *Storage) SetWithExpiry(key, value string, expiresAt time.Time) {
    s.mu.Lock()
    defer s.mu.Unlock()
    
    s.Data[key] = &StorageItem{
        Value:     value,
        ExpiresAt: expiresAt,
    }
}

func (s *Storage) GetAllKeys() []string {
    s.mu.RLock()
    defer s.mu.RUnlock()
    
    keys := make([]string, 0)
    now := time.Now()
    
    for key, item := range s.Data {
        if item.ExpiresAt.IsZero() || now.Before(item.ExpiresAt) {
            keys = append(keys, key)
        }
    }
    
    return keys
}

func (s *Storage) Get(key string) (interface{}, bool) {
    s.mu.RLock()
    item, exists := s.Data[key]
    if !exists {
        s.mu.RUnlock()
        return "", false
    }
    
    if !item.ExpiresAt.IsZero() && time.Now().After(item.ExpiresAt) {
        s.mu.RUnlock()         
        s.mu.Lock()
        delete(s.Data, key)
        s.mu.Unlock()
        return "", false
    }
    val := item.Value
    s.mu.RUnlock()
    return val, true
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

func (s *Storage) Delete(key string) bool {
    s.mu.Lock()
    defer s.mu.Unlock()
    _, exists := s.Data[key]
    if exists {
        delete(s.Data, key)
    }
    return exists
}
