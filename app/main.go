package main

import (
    "bufio"
    "fmt"
    "net"
    "os"
    "strings"
)

var _ = net.Listen
var _ = os.Exit

// Global storage instance
var storage *Storage

func handleConnection(conn net.Conn) {
    defer conn.Close()
    
    respParser := NewResp(bufio.NewReader(conn))
    
    for {
        value, err := respParser.Read()
        if err != nil {
            fmt.Printf("Error reading RESP: %v\n", err)
            return
        }

        if value.typ == "array" && len(value.array) > 0 {
            command := strings.ToUpper(value.array[0].bulk)

            switch command {
            case "PING":
                conn.Write([]byte("+PONG\r\n"))
                
            case "ECHO":
                if len(value.array) >= 2 {
                    message := value.array[1].bulk
                    response := fmt.Sprintf("$%d\r\n%s\r\n", len(message), message)
                    conn.Write([]byte(response))
                } else {
                    conn.Write([]byte("-ERR wrong number of arguments for 'echo' command\r\n"))
                }
                
            case "SET":
                HandleSetCommand(conn, value.array, storage)
                
            case "GET":
                HandleGetCommand(conn, value.array, storage)
                
            default:
                conn.Write([]byte("-ERR unknown command\r\n"))
            }
        }
    }
}

func main() {
    fmt.Println("Logs from your program will appear here!")
    
    storage = NewStorage()
    
    l, err := net.Listen("tcp", "0.0.0.0:6379")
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
