package main

import (
    "container/list"
    "net"
    "fmt"
    "github.com/codecrafters-io/redis-starter-go/app/resp"
)

func HandleRpushCommand(conn net.Conn, args []resp.Value, lists map[string]*list.List) {
    if len(args) < 3 {
        conn.Write([]byte("-ERR wrong number of arguments for 'rpush' command\r\n"))
        return
    }
	
    key := args[1].Bulk
    
    if lists[key] == nil {
        lists[key] = list.New()
    }
    
    currentList := lists[key]
    
    elementsAdded := 0
    for i := 2; i < len(args); i++ {
        element := args[i].Bulk
        currentList.PushBack(element)
        elementsAdded++
    }
    
    response := fmt.Sprintf(":%d\r\n", currentList.Len())
    conn.Write([]byte(response))
}
