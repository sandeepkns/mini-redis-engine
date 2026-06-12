// tests/concurrency_test.go
package tests

import (
	"fmt"
	"sync"
	"testing"

	"mini-redis-engine/pkg/storage"
)

func TestConcurrentSetAndGet(t *testing.T) {
	// 1. Initialize our sharded map architecture
	concurrentDb := storage.NewShardedMap()

	var wg sync.WaitGroup
	workerCount := 100 // Total concurrent goroutines attacking the map shards
	iterations := 50   // Writes/reads per worker loop

	// 2. Spawn concurrent Writers
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				key := fmt.Sprintf("worker_%d_key_%d", workerID, j)
				value := fmt.Sprintf("val_%d", j)
				concurrentDb.Set(key, value)
			}
		}(i)
	}

	// 3. Spawn concurrent Readers matching key space targets
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				key := fmt.Sprintf("worker_%d_key_%d", workerID, j)
				concurrentDb.Get(key)
			}
		}(i)
	}

	// Wait for all execution pipelines to safely terminate
	wg.Wait()
}
