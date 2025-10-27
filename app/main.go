package main

import (
	"bufio"
	"container/list"
	"flag"
	"fmt"
	"net"
	"os"
	"strings"

	"github.com/codecrafters-io/redis-starter-go/app/resp"
)

var _ = net.Listen
var _ = os.Exit

// Global storage instance
var storage *resp.Storage

var lists map[string]*list.List


func handleConnection(conn net.Conn) {
    defer conn.Close()
    
    respParser := resp.NewResp(bufio.NewReader(conn))
    
    for {
        value, err := respParser.Read()
        if err != nil {
            fmt.Printf("Error reading RESP: %v\n", err)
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

            default:
                conn.Write([]byte("-ERR unknown command\r\n"))
            }
        }
    }
}

func main() {
    fmt.Println("Logs from your program will appear here!")
    
    storage = resp.NewStorage()
    lists = make(map[string]*list.List)

    ReplInfo = &ReplicationInfo{}
    
    port := flag.Int("port", 6379, "port number to listen on")
    flag.StringVar(&ReplInfo.ReplicaOf, "replicaof", "", "replicaof master host and port")
    flag.Parse()

    if ReplInfo.ReplicaOf != "" {
        go func() {
            parts := strings.Split(ReplInfo.ReplicaOf, " ")
            if len(parts) == 2 {
                host, hostPort := parts[0], parts[1]
                addr := fmt.Sprintf("%s:%s", host, hostPort)
                conn, err := net.Dial("tcp", addr)
                if err != nil {
                    return
                }
                defer conn.Close()
                reader := bufio.NewReader(conn)

                conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
                ok, _ := reader.ReadString('\n')
                if ok != "+OK\r\n"{}
                conn.Write([]byte("*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n6380\r\n"))
                _, _ = reader.ReadString('\n')
                
                conn.Write([]byte("*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n"))
                _, _ = reader.ReadString('\n')
            }
        }()
    }
    
    address := fmt.Sprintf("0.0.0.0:%d", *port)
    l, err := net.Listen("tcp", address)
    if err != nil {
        fmt.Println("Failed to bind to port 6379")
        os.Exit(1)
    }
    
    for {
        conn, err := l.Accept()
        if err != nil {
            fmt.Println("Error accepting connection: ", err.Error())
            continue
        }
        go handleConnection(conn)
    }
}
