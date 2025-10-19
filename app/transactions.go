package main
import (
    "github.com/codecrafters-io/redis-starter-go/app/resp"
    "net"
    "fmt"
    "strconv" 
)

func HandleIncrCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
    if len(args) < 2 {  
        conn.Write([]byte("-ERR wrong number of arguments for 'incr' command\r\n"))
        return
    }

    key := args[1].Bulk
    
    value, exists := storage.Get(key)
    
    var newValue int
    if !exists {
        newValue = 1
        storage.Set(key, fmt.Sprintf("%d", newValue))
    } else {
        strValue, ok := value.(string)
        if !ok {
            conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
            return
        }
        
        currentValue, err := strconv.Atoi(strValue)
        if err != nil {
            conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
            return
        }
        
        newValue = currentValue + 1
        storage.Set(key, fmt.Sprintf("%d", newValue))
    }
    
    response := fmt.Sprintf(":%d\r\n", newValue)
    conn.Write([]byte(response))
}

func HandleMultiCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
	response := "+OK\r\n";
	conn.Write([]byte(response))
}

func HandleExecCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
	response := "-ERR EXEC without MULTI\r\n";
	conn.Write([]byte(response))
}
