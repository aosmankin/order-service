package cache

import (
	"order-service/internal/model"
	"sync"
)

type InMemoryCache struct {
	data map[string]*model.Order
	mu   sync.RWMutex
}

func NewInMemoryCache() *InMemoryCache {
	return &InMemoryCache{
		data: make(map[string]*model.Order),
	}
}

func (c *InMemoryCache) Get(key string) (*model.Order, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	data, ok := c.data[key]
	return data, ok
}

func (c *InMemoryCache) Set(key string, value *model.Order) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data[key] = value
}
