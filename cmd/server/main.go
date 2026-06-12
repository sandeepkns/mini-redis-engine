// cmd/server/main.go
package main

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"

	"mini-redis-engine/pkg/protocol"
	"mini-redis-engine/pkg/storage"
	"mini-redis-engine/pkg/wal"
)

const (
	Port    = "6379"
	Host    = "127.0.0.1"
	WalPath = "redo.wal"
)

var db storage.ShardedMap
var walLogger *wal.WAL

func main() {
	db = storage.NewShardedMap()

	// 1. Initialize the Write-Ahead Log
	var err error
	walLogger, err = wal.OpenWAL(WalPath)
	if err != nil {
		log.Fatalf("Critical error initializing storage engine WAL: %v", err)
	}
	defer walLogger.Close()

	// 2. Crash Recovery Phase: Replay historical logs if they exist
	recoverDatabaseState(WalPath)

	address := net.JoinHostPort(Host, Port)
	fmt.Printf("--- Starting Durability-Backed Mini-Redis Server on %s ---\n", address)

	listener, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatalf("Failed to bind to port %s: %v\n", Port, err)
	}
	defer listener.Close()

	fmt.Println("Server is live and listening for operations...")

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Error accepting connection: %v\n", err)
			continue
		}
		go handleClient(conn)
	}
}

// recoverDatabaseState processes local disk logs to populate RAM on startup
func recoverDatabaseState(path string) {
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return // Fresh database instance
	} else if err != nil {
		log.Fatalf("Failed to open WAL file for recovery: %v", err)
	}
	defer file.Close()

	fmt.Println("Analyzing write-ahead logs to recover state...")
	reader := bufio.NewReader(file)
	count := 0

	for {
		args, err := protocol.ParseCommand(reader)
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Printf("WAL parse recovery finished or paused due to: %v", err)
			break
		}

		if len(args) >= 3 && strings.ToUpper(args[0]) == "SET" {
			db.Set(args[1], args[2])
			count++
		}
	}
	if count > 0 {
		fmt.Printf("Recovery successful! Replayed %d transactions from disk.\n", count)
	}
}

func handleClient(conn net.Conn) {
	defer conn.Close()
	reader := bufio.NewReader(conn)

	for {
		args, err := protocol.ParseCommand(reader)
		if err != nil {
			return
		}

		if len(args) == 0 {
			conn.Write([]byte("-ERR empty command\r\n"))
			continue
		}

		mainCommand := strings.ToUpper(args[0])
		switch mainCommand {
		case "PING":
			conn.Write([]byte("+PONG\r\n"))

		case "SET":
			if len(args) < 3 {
				conn.Write([]byte("-ERR wrong number of arguments for 'set' command\r\n"))
				continue
			}
			key := args[1]
			value := args[2]

			// A. Reconstruct raw input payload back to matching RESP protocol for file saving
			var rawResp string
			rawResp = fmt.Sprintf("*3\r\n$%d\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",
				len("SET"), len(key), key, len(value), value)

			// B. Persist data to disk first
			err := walLogger.WriteCommand([]byte(rawResp))
			if err != nil {
				log.Printf("Disk storage failure! Dropping mutation request: %v", err)
				conn.Write([]byte("-ERR internal disk sync breakdown\r\n"))
				continue
			}

			// C. Apply operation inside fast RAM
			db.Set(key, value)
			conn.Write([]byte("+OK\r\n"))

		case "GET":
			if len(args) < 2 {
				conn.Write([]byte("-ERR wrong number of arguments for 'get' command\r\n"))
				continue
			}
			key := args[1]
			value, exists := db.Get(key)
			if !exists {
				conn.Write([]byte("$-1\r\n"))
			} else {
				response := fmt.Sprintf("$%d\r\n%s\r\n", len(value), value)
				conn.Write([]byte(response))
			}

		default:
			response := fmt.Sprintf("-ERR unknown command '%s'\r\n", mainCommand)
			conn.Write([]byte(response))
		}
	}
}
