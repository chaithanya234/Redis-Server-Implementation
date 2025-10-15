package main

import (
	"container/list"
	"fmt"
	"net"
	"strconv"

	"github.com/codecrafters-io/redis-starter-go/app/resp"
)
func sameSign(startIdx, lastIdx int) bool {
    return (startIdx > 0 && lastIdx > 0) || (startIdx < 0 && lastIdx < 0)
}
func HandlePushCommand(conn net.Conn, args []resp.Value, lists map[string]*list.List, pushBack bool) {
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
    if pushBack {
        for i := 2; i < len(args); i++ {
            element := args[i].Bulk
            currentList.PushBack(element)
            elementsAdded++
        }
    } else {
        for i := 2; i < len(args); i++ {
            element := args[i].Bulk
            currentList.PushFront(element)
            elementsAdded++
        }
    }

    
    response := fmt.Sprintf(":%d\r\n", currentList.Len())
    conn.Write([]byte(response))
}

func HandleLrangeCommand(conn net.Conn, args []resp.Value, lists map[string]*list.List) {
	if len(args) != 4 {
        conn.Write([]byte("-ERR wrong number of arguments for 'lrange' command\r\n"))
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

	currentList, exists := lists[key]
    signCheck := sameSign(startIdx, lastIdx)
	if !exists || startIdx >= currentList.Len() || ((signCheck) && (startIdx > lastIdx)) {
		response := "*0\r\n"
    	conn.Write([]byte(response))
		return	
	}

	if lastIdx >= currentList.Len() {
		lastIdx = currentList.Len()
	}

    if lastIdx < 0 && -currentList.Len() > lastIdx {
        lastIdx = 0
    }

    if startIdx < 0 {
        startIdx = currentList.Len() + startIdx
    }

    if lastIdx < 0 {
        lastIdx = currentList.Len() + lastIdx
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

func HandleLlenCommand(conn net.Conn, args []resp.Value, lists map[string]*list.List) {
    if len(args) != 2 {
        conn.Write([]byte("-ERR wrong number of arguments for 'llen' command\r\n"))
        return
    }

    key := args[1].Bulk
    currentList, exists := lists[key]

     if !exists || currentList == nil {
        response := ":0\r\n"
        conn.Write([]byte(response))
        return
    }

    response := fmt.Sprintf(":%d\r\n", currentList.Len())
    conn.Write([]byte(response))
}

func popBack(l *list.List) interface{} {
    if l.Len() == 0 {
        return nil
    }
    
    back := l.Back()
    value := back.Value
    l.Remove(back)
    return value
}

func popFront(l *list.List) interface{} {
    if l.Len() == 0 {
        return nil
    }
    
    front := l.Front()
    value := front.Value
    l.Remove(front)
    return value
}

func HandleLpopCommand(conn net.Conn, args []resp.Value, lists map[string]*list.List) {
    if len(args) < 2 || len(args) > 3 {
        conn.Write([]byte("-ERR wrong number of arguments for 'lpop' command\r\n"))
        return
    }

    key := args[1].Bulk
    currentList, exists := lists[key]
    if !exists || currentList == nil || currentList.Len() == 0 {
        conn.Write([]byte("$-1\r\n"))  
        return
    }

    // single element
    if len(args) == 2 {
        element := popFront(currentList)
        if element == nil {
            conn.Write([]byte("$-1\r\n"))
            return
        }
        
        if elementStr, ok := element.(string); ok {
            response := fmt.Sprintf("$%d\r\n%s\r\n", len(elementStr), elementStr)
            conn.Write([]byte(response))
        } else {
            elementStr := fmt.Sprintf("%v", element)
            response := fmt.Sprintf("$%d\r\n%s\r\n", len(elementStr), elementStr)
            conn.Write([]byte(response))
        }
        return
    }

    // multiple elements
    countStr := args[2].Bulk
    count, err := strconv.Atoi(countStr)
    if err != nil || count < 0 {
        conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
        return
    }

    if count == 0 {
        conn.Write([]byte("*0\r\n"))
        return
    }

    var poppedElements []string
    for i := 0; i < count && currentList.Len() > 0; i++ {
        element := popFront(currentList)
        if element == nil {
            break
        }
        
        if elementStr, ok := element.(string); ok {
            poppedElements = append(poppedElements, elementStr)
        } else {
            elementStr := fmt.Sprintf("%v", element)
            poppedElements = append(poppedElements, elementStr)
        }
    }

    response := fmt.Sprintf("*%d\r\n", len(poppedElements))
    for _, element := range poppedElements {
        response += fmt.Sprintf("$%d\r\n%s\r\n", len(element), element)
    }
    
    conn.Write([]byte(response))
}
