// pkg/storage/lru.go
package storage

// Node represents a single element inside our doubly linked list tracking memory age
type Node struct {
	key   string
	value string
	prev  *Node
	next  *Node
}

// LRUCache manages the capacity boundaries of our memory state
type LRUCache struct {
	capacity int
	items    map[string]*Node
	head     *Node // Points to the most recently used node
	tail     *Node // Points to the least recently used node
}

// NewLRUCache creates an allocated cache manager for an individual shard
func NewLRUCache(capacity int) *LRUCache {
	return &LRUCache{
		capacity: capacity,
		items:    make(map[string]*Node),
	}
}

// MoveToHead brings an existing node to the front of the list because it was accessed
func (c *LRUCache) MoveToHead(node *Node) {
	if c.head == node {
		return
	}

	// Detach node from its current position
	if node.prev != nil {
		node.prev.next = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	}

	if c.tail == node {
		c.tail = node.prev
	}

	// Attach node at the head position
	if c.head == nil {
		c.head = node
		c.tail = node
	} else {
		node.next = c.head
		node.prev = nil
		c.head.prev = node
		c.head = node
	}
}

// RemoveTail ejects the oldest item from the end of the tracking list
func (c *LRUCache) RemoveTail() *Node {
	if c.tail == nil {
		return nil
	}

	oldTail := c.tail
	if c.head == c.tail {
		c.head = nil
		c.tail = nil
	} else {
		c.tail = c.tail.prev
		c.tail.next = nil
	}
	return oldTail
}
