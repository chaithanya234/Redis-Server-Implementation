package resp

import (
	"fmt"
	"net"
	"strconv"
    "time"
    "bytes"
)

type MockConn struct {
    Buffer *bytes.Buffer
}

func (m *MockConn) Write(b []byte) (n int, err error) {
    return m.Buffer.Write(b)
}

func (m *MockConn) Read(b []byte) (n int, err error) {
    return 0, nil
}

func (m *MockConn) Close() error {
    return nil
}

func (m *MockConn) LocalAddr() net.Addr {
    return nil
}

func (m *MockConn) RemoteAddr() net.Addr {
    return nil
}

func (m *MockConn) SetDeadline(t time.Time) error {
    return nil
}

func (m *MockConn) SetReadDeadline(t time.Time) error {
    return nil
}

func (m *MockConn) SetWriteDeadline(t time.Time) error {
    return nil
}

type QueuedCommand struct {
	Command string
	Args []Value
	Storage *Storage
	Conn net.Conn
}

func HandleIncrCommand(conn net.Conn, args []Value, storage *Storage) {
    if len(args) < 2 {  
        conn.Write([]byte("-ERR wrong number of arguments for 'incr' command\r\n"))
        return
    }

	if IsInTransaction(conn) {
        state := getConnectionState(conn)  
        state.CommandQueue = append(state.CommandQueue, QueuedCommand{  
            Command: "INCR", 
            Args:    args,
            Storage: storage,
            Conn:    conn,
        })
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

func HandleMultiCommand(conn net.Conn, args []Value, storage *Storage) {
	StartTransaction(conn)
	response := "+OK\r\n";
	conn.Write([]byte(response))
}

func ExecuteTransaction(conn net.Conn, storage *Storage) {
    state := getConnectionState(conn)  
    responses := make([]string, len(state.CommandQueue))   
    
    for i, cmd := range state.CommandQueue {  
        buffer := &bytes.Buffer{}
        mockConn := &MockConn{Buffer: buffer}
        
        switch cmd.Command {
        case "SET":
            HandleSetCommand(mockConn, cmd.Args, cmd.Storage)
        case "INCR":
            HandleIncrCommand(mockConn, cmd.Args, cmd.Storage)
        case "GET":
            HandleGetCommand(mockConn, cmd.Args, cmd.Storage)
        default:
            buffer.WriteString("-ERR unknown command\r\n")
        }
        
        responses[i] = buffer.String()
    }
    
    arrayResponse := fmt.Sprintf("*%d\r\n", len(responses))
    for _, response := range responses {
        arrayResponse += response
    }
    
    conn.Write([]byte(arrayResponse))
}



func HandleExecCommand(conn net.Conn, args []Value, storage *Storage) {
    if !IsInTransaction(conn) {
        conn.Write([]byte("-ERR EXEC without MULTI\r\n"))
        return
    }

    ExecuteTransaction(conn, storage)
    EndTransaction(conn)
}

func HandleDiscardCommand(conn net.Conn, args []Value, storage *Storage) {
    if !IsInTransaction(conn) {
        conn.Write([]byte("-ERR DISCARD without MULTI\r\n"))
        return
    }
    response := "+OK\r\n"
    conn.Write([]byte(response))
    EndTransaction(conn)
}

