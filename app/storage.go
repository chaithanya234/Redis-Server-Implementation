package main

import (
    "sync"
    "time"
)

type StorageItem struct {
    Value     string
    ExpiresAt time.Time
}

type Storage struct {
    data map[string]*StorageItem
    mu   sync.RWMutex
}

func NewStorage() *Storage {
    return &Storage{
        data: make(map[string]*StorageItem),
    }
}


func (s *Storage) Set(key, value string) {
    s.mu.Lock()
    defer s.mu.Unlock()
    
    s.data[key] = &StorageItem{
        Value:     value,
        ExpiresAt: time.Time{}, // Zero value = no expiration
    }
}
 
func (s *Storage) SetWithExpiration(key, value string, duration time.Duration) {
    s.mu.Lock()
    defer s.mu.Unlock()
    
    expiresAt := time.Now().Add(duration)
    s.data[key] = &StorageItem{
        Value:     value,
        ExpiresAt: expiresAt,
    }
}

func (s *Storage) Get(key string) (string, bool) {
    s.mu.Lock()
    defer s.mu.Unlock()
    
    item, exists := s.data[key]
    if !exists {
        return "", false
    }
    
    // Check if expired (skip check if ExpiresAt is zero)
    if !item.ExpiresAt.IsZero() && time.Now().After(item.ExpiresAt) {
        delete(s.data, key) // Remove expired key
        return "", false
    }
    
    return item.Value, true
}

func (s *Storage) Unset(key string) bool {
    s.mu.Lock()
    defer s.mu.Unlock()
    
    _, exists := s.data[key]
    if exists {
        delete(s.data, key)
    }
    return exists
}
