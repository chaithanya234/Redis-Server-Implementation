package main

import (
	"bufio"
	"container/list"
	"flag"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"

	"github.com/codecrafters-io/redis-starter-go/app/resp"
)

var (
	storage        *resp.Storage
	lists          map[string]*list.List
	ReplInfo       *ReplicationInfo
	replicaConnsMu sync.Mutex
	replicaConns   []net.Conn
)

type ReplicationInfo struct {
	ReplicaOf        string
	MasterReplId     string
	MasterReplOffset int
}

func AddReplicaConn(conn net.Conn) {
	replicaConnsMu.Lock()
	defer replicaConnsMu.Unlock()
	replicaConns = append(replicaConns, conn)
}

func RemoveReplicaConn(conn net.Conn) {
	replicaConnsMu.Lock()
	defer replicaConnsMu.Unlock()
	for i, c := range replicaConns {
		if c == conn {
			replicaConns = append(replicaConns[:i], replicaConns[i+1:]...)
			c.Close()
			break
		}
	}
}

func PropagateToReplicas(cmd []resp.Value) {
	replicaConnsMu.Lock()
	defer replicaConnsMu.Unlock()
	for i := 0; i < len(replicaConns); i++ {
		c := replicaConns[i]
		var b strings.Builder
		b.WriteString(fmt.Sprintf("*%d\r\n", len(cmd)))
		for _, val := range cmd {
			s := val.Bulk
			b.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(s), s))
		}
		_, err := c.Write([]byte(b.String()))
		if err != nil {
			c.Close()
			replicaConns = append(replicaConns[:i], replicaConns[i+1:]...)
			i--
		}
	}
}

func handleConnection(conn net.Conn) {
	defer conn.Close()
	respParser := resp.NewResp(bufio.NewReader(conn))
	
	for {
		value, err := respParser.Read()
		if err != nil {
			return
		}

		if value.Typ == "array" && len(value.Array) > 0 {
			command := strings.ToUpper(value.Array[0].Bulk)
			switch command {
			case "PING":
				conn.Write([]byte("+PONG\r\n"))
			case "ECHO":
				if len(value.Array) >= 2 {
					message := value.Array[1].Bulk
					response := fmt.Sprintf("$%d\r\n%s\r\n", len(message), message)
					conn.Write([]byte(response))
				} else {
					conn.Write([]byte("-ERR wrong number of arguments for 'echo' command\r\n"))
				}
			case "SET":
				resp.HandleSetCommand(conn, value.Array, storage)
				PropagateToReplicas(value.Array)
			case "DEL":
				resp.HandleDelCommand(conn, value.Array, storage)
				PropagateToReplicas(value.Array)
			case "GET":
				resp.HandleGetCommand(conn, value.Array, storage)
			case "RPUSH":
				HandlePushCommand(conn, value.Array, lists, true)
			case "LPUSH":
				HandlePushCommand(conn, value.Array, lists, false)
			case "LRANGE":
				HandleLrangeCommand(conn, value.Array, lists)
			case "LLEN":
				HandleLlenCommand(conn, value.Array, lists)
			case "LPOP":
				HandleLpopCommand(conn, value.Array, lists)
			case "BLPOP":
				HandleBlpopCommand(conn, value.Array, lists)
			case "TYPE":
				HandleTypeCommand(conn, value.Array, storage)
			case "XADD":
				HandleXaddCommand(conn, value.Array, storage)
			case "XRANGE":
				HandleXrangeCommand(conn, value.Array, storage)
			case "XREAD":
				HandleXreadCommand(conn, value.Array, storage)
			case "INCR":
				resp.HandleIncrCommand(conn, value.Array, storage)
			case "MULTI":
				resp.HandleMultiCommand(conn, value.Array, storage)
			case "EXEC":
				resp.HandleExecCommand(conn, value.Array, storage)
			case "DISCARD":
				resp.HandleDiscardCommand(conn, value.Array, storage)
			case "INFO":
				HandleInfoReplicationCommand(conn, value.Array, storage)
			case "REPLCONF":
				HandleReplConfCommand(conn, value.Array, storage)
			case "PSYNC":
				HandlePsyncCommand(conn, value.Array, storage)
				AddReplicaConn(conn)
				// Keep connection open for propagation - block forever
				select {}
			case "WAIT":
				HandleWaitCommand(conn, value.Array, storage)
			default:
				conn.Write([]byte("-ERR unknown command\r\n"))
			}
		}
	}
}

func handleReplicaCommands(conn net.Conn) {
    reader := bufio.NewReader(conn)
    
    for {
        respParser := resp.NewResp(reader)
        value, err := respParser.Read()
        if err != nil {
            return
        }
        
        cmdBytes := calculateRespBytes(value)
        
        if value.Typ == "array" && len(value.Array) > 0 {
            command := strings.ToUpper(value.Array[0].Bulk)
            
            if command == "REPLCONF" && len(value.Array) > 1 && strings.ToUpper(value.Array[1].Bulk) == "GETACK" {
                response := fmt.Sprintf("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$%d\r\n%d\r\n", 
                    len(fmt.Sprintf("%d", ReplInfo.MasterReplOffset)), 
                    ReplInfo.MasterReplOffset)
                conn.Write([]byte(response))
                ReplInfo.MasterReplOffset += cmdBytes
                continue
            }
            
            switch command {
            case "SET":
                resp.HandleSetCommand(nil, value.Array, storage)
            case "DEL":
                resp.HandleDelCommand(nil, value.Array, storage)
            case "INCR":
                resp.HandleIncrCommand(nil, value.Array, storage)
            case "XADD":
                HandleXaddCommand(nil, value.Array, storage)
            case "PING":
                // no response
            default:
            }
            
            ReplInfo.MasterReplOffset += cmdBytes
        }
    }
}

func calculateRespBytes(value resp.Value) int {
    if value.Typ != "array" {
        return 0
    }
    
    count := len(value.Array)
    total := len(fmt.Sprintf("*%d\r\n", count))
    
    for _, item := range value.Array {
        bulk := item.Bulk
        // $<length>\r\n<data>\r\n
        total += len(fmt.Sprintf("$%d\r\n", len(bulk)))
        total += len(bulk)
        total += 2 // \r\n
    }
    
    return total
}


func main() {
	fmt.Println("Logs from your program will appear here!")

	storage = resp.NewStorage()
	lists = make(map[string]*list.List)

	ReplInfo = &ReplicationInfo{
		MasterReplId:     "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb",
		MasterReplOffset: 0,
	}

	port := flag.Int("port", 6379, "port number to listen on")
	flag.StringVar(&ReplInfo.ReplicaOf, "replicaof", "", "replicaof master host and port")
	flag.Parse()

	address := fmt.Sprintf("0.0.0.0:%d", *port)
	l, err := net.Listen("tcp", address)
	if err != nil {
		fmt.Println("Failed to bind to port", *port)
		os.Exit(1)
	}

	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				fmt.Println("Error accepting connection:", err)
				continue
			}
			go handleConnection(conn)
		}
	}()

	if ReplInfo.ReplicaOf != "" {
		HandleHandShake()
	}

	select {}
}
