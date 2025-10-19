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

    if IsInTransaction(conn) {
        state := getConnectionState(conn)  
        state.CommandQueue = append(state.CommandQueue, QueuedCommand{  
            Command: "GET",
            Args:    args,
            Storage: storage,
            Conn:    conn,
        })
        conn.Write([]byte("+QUEUED\r\n"))
        return
    }

    key := args[1].Bulk
    value, exists := storage.Get(key)

    if !exists {
        conn.Write([]byte("$-1\r\n")) 
        return
    }

    var valueStr string
    switch v := value.(type) {
    case string:
        valueStr = v
    case []byte:
        valueStr = string(v)
    default:
        valueStr = fmt.Sprintf("%v", v)
    }

    response := fmt.Sprintf("$%d\r\n%s\r\n", len(valueStr), valueStr)
    conn.Write([]byte(response))
}
