package main

import (
	"container/list"
	"fmt"
	"net"
	"strconv"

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

func HandleLrangeCommand(conn net.Conn, args []resp.Value, lists map[string]*list.List) {
	if len(args) != 4 {
        conn.Write([]byte("-ERR wrong number of arguments for 'rpush' command\r\n"))
        return
    }

	key := args[1].Bulk
	startIdx, err := strconv.Atoi(args[2].Bulk)
	if err != nil {
		response := "*0\r\n"
    	conn.Write([]byte(response))
	}
	lastIdx, err := strconv.Atoi(args[3].Bulk)
	if err != nil {
		response := "*0\r\n"
    	conn.Write([]byte(response))
	}
	currentList, exits := lists[key]
	if !exits || startIdx >= currentList.Len() || startIdx > lastIdx {
		response := "*0\r\n"
    	conn.Write([]byte(response))
		return	
	}

	if lastIdx >= currentList.Len() {
		lastIdx = currentList.Len()
	}

	var elements []string
    i := 0
    for e := currentList.Front(); e != nil; e = e.Next() {
        if i >= startIdx && i <= lastIdx {
            if value, ok := e.Value.(string); ok {  
                elements = append(elements, value)
            }
        }
        if i > lastIdx {
            break  
        }
        i++
    }
    
    response := fmt.Sprintf("*%d\r\n", len(elements))
    for _, element := range elements {
        response += fmt.Sprintf("$%d\r\n%s\r\n", len(element), element)  
    }
    
    conn.Write([]byte(response))
}
