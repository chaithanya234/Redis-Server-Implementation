package main

import (
    "container/list"
    "context"
    "fmt"
    "net"
    "strconv"
    "sync"
    "time"

    "github.com/codecrafters-io/redis-starter-go/app/resp"
)

type BlockedClients struct {
    conn     net.Conn
    key      string
    unblock  chan string
    timeout  time.Duration
    ctx      context.Context
    cancel   context.CancelFunc
}

var (
    blockedClients = make(map[string][]*BlockedClients)
    clientsMutex sync.RWMutex
)

func sameSign(startIdx, lastIdx int) bool {
    return (startIdx > 0 && lastIdx > 0) || (startIdx < 0 && lastIdx < 0)
}

func notifyBlockedClients(key string, lists map[string]*list.List) {
    clientsMutex.Lock()
    defer clientsMutex.Unlock()
    
    clients, exists := blockedClients[key]
    if !exists || len(clients) == 0 {
        return
    }
    
    currentList := lists[key]
    if currentList == nil || currentList.Len() == 0 {
        return
    }
    
    // Notify clients in FIFO order (first blocked, first served)
    for len(clients) > 0 && currentList.Len() > 0 {
        client := clients[0]
        clients = clients[1:]
        
        element := popFront(currentList)
        if element == nil {
            break
        }
        
        select {
        case client.unblock <- element.(string):
        default:
        }
    }
    
    if len(clients) == 0 {
        delete(blockedClients, key)
    } else {
        blockedClients[key] = clients
    }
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
    
    // Notify blocked clients after adding elements
    notifyBlockedClients(key, lists)
    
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
        return
    }
    lastIdx, err := strconv.Atoi(args[3].Bulk)
    if err != nil {
        response := "*0\r\n"
        conn.Write([]byte(response))
        return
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

func HandleBlpopCommand(conn net.Conn, args []resp.Value, lists map[string]*list.List) {
    if len(args) != 3 {
        conn.Write([]byte("-ERR wrong number of arguments for 'blpop' command\r\n"))
        return
    }

    key := args[1].Bulk
    timeoutStr := args[2].Bulk
    
    timeout, err := strconv.ParseFloat(timeoutStr, 64)
    if err != nil {
        conn.Write([]byte("-ERR timeout is not a float or out of range\r\n"))
        return
    }

    currentList, exists := lists[key]
    if exists && currentList != nil && currentList.Len() > 0 {
        element := popFront(currentList)
        if element != nil {
            elementStr, ok := element.(string)
            if !ok {
                elementStr = fmt.Sprintf("%v", element)
            }
            
            response := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", 
                len(key), key, len(elementStr), elementStr)
            conn.Write([]byte(response))
        }
        return
    }

    var ctx context.Context
    var cancel context.CancelFunc
    
    if timeout == 0 {
        ctx, cancel = context.WithCancel(context.Background())
    } else {
        ctx, cancel = context.WithTimeout(context.Background(), 
            time.Duration(timeout*float64(time.Second)))
    }

    // Create blocked client
    client := &BlockedClients{
        conn:    conn,
        key:     key,
        unblock: make(chan string, 1),
        timeout: time.Duration(timeout * float64(time.Second)),
        ctx:     ctx,
        cancel:  cancel,
    }

    clientsMutex.Lock()
    blockedClients[key] = append(blockedClients[key], client)
    clientsMutex.Unlock()

    // Wait for element or timeout
    go func() {
        defer cancel()
        
        select {
        case element := <-client.unblock:
            response := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", 
                len(key), key, len(element), element)
            conn.Write([]byte(response))
            
        case <-ctx.Done():
            if timeout > 0 {
                conn.Write([]byte("*-1\r\n"))
            }
            
            clientsMutex.Lock()
            clients := blockedClients[key]
            for i, c := range clients {
                if c == client {
                    blockedClients[key] = append(clients[:i], clients[i+1:]...)
                    break
                }
            }
            if len(blockedClients[key]) == 0 {
                delete(blockedClients, key)
            }
            clientsMutex.Unlock()
        }
    }()
}
