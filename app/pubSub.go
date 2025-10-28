package main

import (
    "fmt"
    "net"
    "strings"
    "sync"

    "github.com/codecrafters-io/redis-starter-go/app/resp"
)

type PubSubManager struct {
    channels map[string]map[net.Conn]bool
    mu       sync.RWMutex
}

type ClientSubscriptions struct {
    channels map[string]bool
    mu       sync.RWMutex
}

var (
    pubSubManager       *PubSubManager
    clientSubscriptions map[net.Conn]*ClientSubscriptions
    clientSubsMu        sync.RWMutex
)

func init() {
    pubSubManager = &PubSubManager{
        channels: make(map[string]map[net.Conn]bool),
    }
    clientSubscriptions = make(map[net.Conn]*ClientSubscriptions)
}

func getClientSubscriptions(conn net.Conn) *ClientSubscriptions {
    clientSubsMu.Lock()
    defer clientSubsMu.Unlock()
    
    if _, exists := clientSubscriptions[conn]; !exists {
        clientSubscriptions[conn] = &ClientSubscriptions{
            channels: make(map[string]bool),
        }
    }
    return clientSubscriptions[conn]
}

func isClientSubscribed(conn net.Conn) bool {
    clientSubsMu.RLock()
    defer clientSubsMu.RUnlock()
    
    if clientSubs, exists := clientSubscriptions[conn]; exists {
        clientSubs.mu.RLock()
        defer clientSubs.mu.RUnlock()
        return len(clientSubs.channels) > 0
    }
    return false
}

func removeClientSubscriptions(conn net.Conn) {
    clientSubsMu.Lock()
    defer clientSubsMu.Unlock()
    
    if clientSubs, exists := clientSubscriptions[conn]; exists {
        clientSubs.mu.Lock()
        channels := make([]string, 0, len(clientSubs.channels))
        for channel := range clientSubs.channels {
            channels = append(channels, channel)
        }
        clientSubs.mu.Unlock()
        
        pubSubManager.mu.Lock()
        for _, channel := range channels {
            if subscribers, exists := pubSubManager.channels[channel]; exists {
                delete(subscribers, conn)
                if len(subscribers) == 0 {
                    delete(pubSubManager.channels, channel)
                }
            }
        }
        pubSubManager.mu.Unlock()
        
        delete(clientSubscriptions, conn)
    }
}

func isCommandAllowedInSubscribedMode(command string) bool {
    allowedCommands := map[string]bool{
        "SUBSCRIBE":    true,
        "UNSUBSCRIBE":  true,
        "PSUBSCRIBE":   true,
        "PUNSUBSCRIBE": true,
        "PING":         true,
        "QUIT":         true,
        "RESET":        true,
    }
    return allowedCommands[strings.ToUpper(command)]
}

func HandleSubscribeCommand(conn net.Conn, args []resp.Value) {
    if len(args) < 2 {
        conn.Write([]byte("-ERR wrong number of arguments for 'subscribe' command\r\n"))
        return
    }
    
    clientSubs := getClientSubscriptions(conn)
    
    for i := 1; i < len(args); i++ {
        channel := args[i].Bulk
        
        clientSubs.mu.Lock()
        alreadySubscribed := clientSubs.channels[channel]
        if !alreadySubscribed {
            clientSubs.channels[channel] = true
        }
        channelCount := len(clientSubs.channels)
        clientSubs.mu.Unlock()
        
        if !alreadySubscribed {
            pubSubManager.mu.Lock()
            if _, exists := pubSubManager.channels[channel]; !exists {
                pubSubManager.channels[channel] = make(map[net.Conn]bool)
            }
            pubSubManager.channels[channel][conn] = true
            pubSubManager.mu.Unlock()
        }
        
        response := fmt.Sprintf("*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:%d\r\n", 
            len(channel), channel, channelCount)
        conn.Write([]byte(response))
    }
}

func HandlePublishCommand(conn net.Conn, args []resp.Value) {
    if len(args) != 3 {
        conn.Write([]byte("-ERR wrong number of arguments for 'publish' command\r\n"))
        return
    }
    
    channel := args[1].Bulk
    message := args[2].Bulk
    
    pubSubManager.mu.RLock()
    subscribers, exists := pubSubManager.channels[channel]
    subscriberCount := 0
    if exists {
        subscriberCount = len(subscribers)
    }
    pubSubManager.mu.RUnlock()
    
    if exists {
        messageResponse := fmt.Sprintf("*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", 
            len(channel), channel, len(message), message)
        
        pubSubManager.mu.RLock()
        for subscriber := range subscribers {
            subscriber.Write([]byte(messageResponse))
        }
        pubSubManager.mu.RUnlock()
    }
    
    response := fmt.Sprintf(":%d\r\n", subscriberCount)
    conn.Write([]byte(response))
}

func HandleUnsubscribeCommand(conn net.Conn, args []resp.Value) {
    clientSubs := getClientSubscriptions(conn)
    
    if len(args) < 2 {
        clientSubs.mu.Lock()
        channels := make([]string, 0, len(clientSubs.channels))
        for channel := range clientSubs.channels {
            channels = append(channels, channel)
        }
        clientSubs.mu.Unlock()
        
        if len(channels) == 0 {
            response := fmt.Sprintf("*3\r\n$11\r\nunsubscribe\r\n$-1\r\n:%d\r\n", 0)
            conn.Write([]byte(response))
            return
        }
        
        for _, channel := range channels {
            unsubscribeFromChannel(conn, channel, clientSubs)
        }
    } else {
        for i := 1; i < len(args); i++ {
            channel := args[i].Bulk
            unsubscribeFromChannel(conn, channel, clientSubs)
        }
    }
}

func unsubscribeFromChannel(conn net.Conn, channel string, clientSubs *ClientSubscriptions) {
    clientSubs.mu.Lock()
    wasSubscribed := clientSubs.channels[channel]
    if wasSubscribed {
        delete(clientSubs.channels, channel)
    }
    channelCount := len(clientSubs.channels)
    clientSubs.mu.Unlock()
    
    if wasSubscribed {
        pubSubManager.mu.Lock()
        if subscribers, exists := pubSubManager.channels[channel]; exists {
            delete(subscribers, conn)
            if len(subscribers) == 0 {
                delete(pubSubManager.channels, channel)
            }
        }
        pubSubManager.mu.Unlock()
    }
    
    response := fmt.Sprintf("*3\r\n$11\r\nunsubscribe\r\n$%d\r\n%s\r\n:%d\r\n", 
        len(channel), channel, channelCount)
    conn.Write([]byte(response))
}
