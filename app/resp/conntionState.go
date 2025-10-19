package resp

import (
	"sync"
	"net"

)
type ConnectionState struct {
    InTransaction bool
    CommandQueue  []QueuedCommand
}

var connectionStates = make(map[net.Conn]*ConnectionState)
var connectionMutex sync.RWMutex

func getConnectionState(conn net.Conn) *ConnectionState {
    connectionMutex.RLock()
    state, exists := connectionStates[conn]
    connectionMutex.RUnlock()
    
    if !exists {
        connectionMutex.Lock()
        state = &ConnectionState{
            InTransaction: false,
            CommandQueue:  []QueuedCommand{},
        }
        connectionStates[conn] = state
        connectionMutex.Unlock()
    }
    
    return state
}

func IsInTransaction(conn net.Conn) bool {
    return getConnectionState(conn).InTransaction
}

func StartTransaction(conn net.Conn) {
    state := getConnectionState(conn)
    state.InTransaction = true
    state.CommandQueue = []QueuedCommand{}
}

func EndTransaction(conn net.Conn) {
    state := getConnectionState(conn)
    state.InTransaction = false
    state.CommandQueue = []QueuedCommand{}
}
