package main

import (
	"fmt"
	"net"
	"strconv"

	"github.com/codecrafters-io/redis-starter-go/app/resp"
)

func HandleIncrCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
    if len(args) < 2 {  
        conn.Write([]byte("-ERR wrong number of arguments for 'incr' command\r\n"))
        return
    }

	if storage.IsInTransaction() == true {
		conn.Write([]byte("+QUEUED\r\n"))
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
	storage.StartTransaction()
	response := "+OK\r\n";
	conn.Write([]byte(response))
}

func HandleExecCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
	if storage.IsInTransaction() == false {
		response := "-ERR EXEC without MULTI\r\n";
		conn.Write([]byte(response))
		return
	}

	storage.EndTransaction()

	response := "*0\r\n"
    conn.Write([]byte(response))
}
