package resp

import (
    "fmt"
    "net"
)

func HandleGetCommand(conn net.Conn, args []Value, storage *Storage) {
    if len(args) != 2 {
        conn.Write([]byte("-ERR wrong number of arguments for 'get' command\r\n"))
        return
    }
    
    key := args[1].Bulk
    value, exists := storage.Get(key)
    
    if !exists {
        conn.Write([]byte("$-1\r\n")) // NULL bulk string
        return
    }
    
    response := fmt.Sprintf("$%d\r\n%s\r\n", len(value), value)
    conn.Write([]byte(response))
}


