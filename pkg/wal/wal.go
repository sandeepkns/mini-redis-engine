// pkg/wal/wal.go
package wal

import (
	"os"
	"sync"
)

// WAL handles writing mutations safely to non-volatile storage
type WAL struct {
	mu   sync.Mutex
	file *os.File
}

// OpenWAL initializes or opens an existing transaction log file
func OpenWAL(filepath string) (*WAL, error) {
	// Open the file in Append-Only, Write-Only, and Create-If-Missing mode
	file, err := os.OpenFile(filepath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		return nil, err
	}
	return &WAL{file: file}, nil
}

// WriteCommand serializes and appends a mutated RESP slice straight onto the disk
func (w *WAL) WriteCommand(rawBytes []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Append data to the file buffer
	if _, err := w.file.Write(rawBytes); err != nil {
		return err
	}

	// Force the operating system filesystem buffers to flush to physical storage
	return w.file.Sync()
}

// Close safely locks down our storage descriptor
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}
