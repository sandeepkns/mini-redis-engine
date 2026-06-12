// pkg/storage/cache.go
package storage

import (
	"sync"
)

// ShardCount defines how many internal maps we split our database into
const ShardCount = 32

// MaxEntriesPerShard sets a maximum ceiling for testing eviction (e.g., max 2 keys per shard)
const MaxEntriesPerShard = 2

type Shard struct {
	mu  sync.RWMutex
	lru *LRUCache
}

type ShardedMap []*Shard

func NewShardedMap() ShardedMap {
	shards := make(ShardedMap, ShardCount)
	for i := 0; i < ShardCount; i++ {
		shards[i] = &Shard{
			lru: NewLRUCache(MaxEntriesPerShard),
		}
	}
	return shards
}

func fnv32(key string) uint32 {
	const prime32 = 16777619
	var hash uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		hash *= prime32
		hash ^= uint32(key[i])
	}
	return hash
}

func (m ShardedMap) getShard(key string) *Shard {
	hashedKey := fnv32(key)
	shardIndex := hashedKey % ShardCount
	return m[shardIndex]
}

// Set saves a value, updating position or dropping stale nodes if over capacity
func (m ShardedMap) Set(key string, value string) {
	shard := m.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	cache := shard.lru

	// Case 1: Key already exists, update value and bump to head
	if node, exists := cache.items[key]; exists {
		node.value = value
		cache.MoveToHead(node)
		return
	}

	// Case 2: Over capacity ceiling, evict oldest element from tail
	if len(cache.items) >= cache.capacity {
		evictedNode := cache.RemoveTail()
		if evictedNode != nil {
			delete(cache.items, evictedNode.key)
		}
	}

	// Case 3: Create a fresh new node
	newNode := &Node{key: key, value: value}
	cache.items[key] = newNode

	// Insert at head
	if cache.head == nil {
		cache.head = newNode
		cache.tail = newNode
	} else {
		newNode.next = cache.head
		cache.head.prev = newNode
		cache.head = newNode
	}
}

// Get reads the item and updates its chronological ranking inside the LRU list
func (m ShardedMap) Get(key string) (string, bool) {
	shard := m.getShard(key)
	shard.mu.Lock() // Upgraded to write lock because updating LRU sequence handles node pointer changes
	defer shard.mu.Unlock()

	cache := shard.lru
	if node, exists := cache.items[key]; exists {
		cache.MoveToHead(node) // Target key was touched, update cache popularity
		return node.value, true
	}

	return "", false
}
