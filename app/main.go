package main

import (
    "bufio"
    "container/list"
    "flag"
    "fmt"
    "net"
    "os"
    "strings"
    "sync"

    "github.com/codecrafters-io/redis-starter-go/app/resp"
)

type ReplicaInfo struct {
    conn   net.Conn
    offset int
    mu     sync.Mutex
}

var (
    storage        *resp.Storage
    lists          map[string]*list.List
    ReplInfo       *ReplicationInfo
    replicaConnsMu sync.Mutex
    replicaConns   []*ReplicaInfo
    config         Config
)

type ReplicationInfo struct {
    ReplicaOf        string
    MasterReplId     string
    MasterReplOffset int
    ReplicaOffset    int
    mu               sync.Mutex
}

func AddReplicaConn(conn net.Conn) {
    replicaConnsMu.Lock()
    defer replicaConnsMu.Unlock()
    replicaConns = append(replicaConns, &ReplicaInfo{
        conn:   conn,
        offset: 0,
    })
}

func RemoveReplicaConn(conn net.Conn) {
    replicaConnsMu.Lock()
    defer replicaConnsMu.Unlock()
    for i, r := range replicaConns {
        if r.conn == conn {
            replicaConns = append(replicaConns[:i], replicaConns[i+1:]...)
            r.conn.Close()
            break
        }
    }
}

func PropagateToReplicas(cmd []resp.Value) int {
    replicaConnsMu.Lock()
    defer replicaConnsMu.Unlock()
    
    var b strings.Builder
    b.WriteString(fmt.Sprintf("*%d\r\n", len(cmd)))
    for _, val := range cmd {
        s := val.Bulk
        b.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(s), s))
    }
    cmdBytes := []byte(b.String())
    bytesWritten := len(cmdBytes)
    
    for i := 0; i < len(replicaConns); i++ {
        r := replicaConns[i]
        _, err := r.conn.Write(cmdBytes)
        if err != nil {
            r.conn.Close()
            replicaConns = append(replicaConns[:i], replicaConns[i+1:]...)
            i--
        }
    }
    
    return bytesWritten
}

func handleConnection(conn net.Conn) {
    defer func() {
        removeClientSubscriptions(conn)
        conn.Close()
    }()
    respParser := resp.NewResp(bufio.NewReader(conn))
    
    for {
        value, err := respParser.Read()
        if err != nil {
            return
        }

        if value.Typ == "array" && len(value.Array) > 0 {
            command := strings.ToUpper(value.Array[0].Bulk)
            
            if isClientSubscribed(conn) && !isCommandAllowedInSubscribedMode(command) {
                errorMsg := fmt.Sprintf("-ERR Can't execute '%s': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n", 
                    strings.ToLower(command))
                conn.Write([]byte(errorMsg))
                continue
            }
            
            switch command {
            case "PING":
                if isClientSubscribed(conn) {
                    conn.Write([]byte("*2\r\n$4\r\npong\r\n$0\r\n\r\n"))
                } else {
                    conn.Write([]byte("+PONG\r\n"))
                }
            case "ECHO":
                if len(value.Array) >= 2 {
                    message := value.Array[1].Bulk
                    response := fmt.Sprintf("$%d\r\n%s\r\n", len(message), message)
                    conn.Write([]byte(response))
                } else {
                    conn.Write([]byte("-ERR wrong number of arguments for 'echo' command\r\n"))
                }
            case "SET":
                resp.HandleSetCommand(conn, value.Array, storage)
                bytesWritten := PropagateToReplicas(value.Array)
                ReplInfo.mu.Lock()
                ReplInfo.MasterReplOffset += bytesWritten
                ReplInfo.mu.Unlock()
            case "DEL":
                resp.HandleDelCommand(conn, value.Array, storage)
                bytesWritten := PropagateToReplicas(value.Array)
                ReplInfo.mu.Lock()
                ReplInfo.MasterReplOffset += bytesWritten
                ReplInfo.mu.Unlock()
            case "GET":
                resp.HandleGetCommand(conn, value.Array, storage)
            case "CONFIG":
                HandleConfigCommand(conn, value.Array)
            case "KEYS":
                HandleKeysCommand(conn, value.Array)
            case "RPUSH":
                HandlePushCommand(conn, value.Array, lists, true)
            case "LPUSH":
                HandlePushCommand(conn, value.Array, lists, false)
            case "LRANGE":
                HandleLrangeCommand(conn, value.Array, lists)
            case "LLEN":
                HandleLlenCommand(conn, value.Array, lists)
            case "LPOP":
                HandleLpopCommand(conn, value.Array, lists)
            case "BLPOP":
                HandleBlpopCommand(conn, value.Array, lists)
            case "TYPE":
                HandleTypeCommand(conn, value.Array, storage)
            case "XADD":
                HandleXaddCommand(conn, value.Array, storage)
            case "XRANGE":
                HandleXrangeCommand(conn, value.Array, storage)
            case "XREAD":
                HandleXreadCommand(conn, value.Array, storage)
            case "INCR":
                resp.HandleIncrCommand(conn, value.Array, storage)
            case "MULTI":
                resp.HandleMultiCommand(conn, value.Array, storage)
            case "EXEC":
                resp.HandleExecCommand(conn, value.Array, storage)
            case "DISCARD":
                resp.HandleDiscardCommand(conn, value.Array, storage)
            case "INFO":
                HandleInfoReplicationCommand(conn, value.Array, storage)
            case "REPLCONF":
                HandleReplConfCommand(conn, value.Array, storage)
            case "PSYNC":
                HandlePsyncCommand(conn, value.Array, storage)
                AddReplicaConn(conn)
                go listenForReplicaAcks(conn)
                select {}
            case "WAIT":
                HandleWaitCommand(conn, value.Array, storage)
            case "SUBSCRIBE":
                HandleSubscribeCommand(conn, value.Array)
            case "UNSUBSCRIBE":
                HandleUnsubscribeCommand(conn, value.Array)
            case "PUBLISH":
                HandlePublishCommand(conn, value.Array)
            case "QUIT":
                return
            case "ZADD":
                HandleZaddCommand(conn, value.Array)
            case "ZRANGE":
                HandleZrangeCommand(conn, value.Array)
            case "ZCARD":
                HandleZcardCommand(conn, value.Array)
            case "ZREM":
                HandleZremCommand(conn, value.Array)
            case "ZRANK":
                HandleZrankCommand(conn, value.Array)
            case "ZSCORE":
                HandleZscoreCommand(conn, value.Array)
            case "GEOADD":
                HandleGeoaddCommand(conn, value.Array)
            case "GEOPOS":
                HandleGeoposCommand(conn, value.Array)
            case "GEODIST":
                HandleGeodistCommand(conn, value.Array)
            case "GEOSEARCH":
                HandleGeosearchCommand(conn, value.Array)

            default:
                conn.Write([]byte("-ERR unknown command\r\n"))
            }
        }
    }
}

func handleReplicaCommands(conn net.Conn, reader *bufio.Reader) {
    for {
        respParser := resp.NewResp(reader)
        value, err := respParser.Read()
        if err != nil {
            fmt.Println("Error reading from master:", err)
            return
        }
        
        cmdBytes := calculateRespBytes(value)
        
        if value.Typ == "array" && len(value.Array) > 0 {
            command := strings.ToUpper(value.Array[0].Bulk)
            
            if command == "REPLCONF" && len(value.Array) > 1 && strings.ToUpper(value.Array[1].Bulk) == "GETACK" {
                ReplInfo.mu.Lock()
                currentOffset := ReplInfo.ReplicaOffset
                ReplInfo.mu.Unlock()
                
                response := fmt.Sprintf("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$%d\r\n%d\r\n", 
                    len(fmt.Sprintf("%d", currentOffset)), 
                    currentOffset)
                conn.Write([]byte(response))
                
                ReplInfo.mu.Lock()
                ReplInfo.ReplicaOffset += cmdBytes
                ReplInfo.mu.Unlock()
                continue
            }
            
            switch command {
            case "SET":
                resp.HandleSetCommand(nil, value.Array, storage)
            case "DEL":
                resp.HandleDelCommand(nil, value.Array, storage)
            case "INCR":
                resp.HandleIncrCommand(nil, value.Array, storage)
            case "XADD":
                HandleXaddCommand(nil, value.Array, storage)
            case "PING":
            default:
            }
            
            ReplInfo.mu.Lock()
            ReplInfo.ReplicaOffset += cmdBytes
            ReplInfo.mu.Unlock()
        }
    }
}

func calculateRespBytes(value resp.Value) int {
    if value.Typ != "array" {
        return 0
    }
    
    count := len(value.Array)
    total := len(fmt.Sprintf("*%d\r\n", count))
    
    for _, item := range value.Array {
        bulk := item.Bulk
        total += len(fmt.Sprintf("$%d\r\n", len(bulk)))
        total += len(bulk)
        total += 2
    }
    
    return total
}

func main() {
    fmt.Println("Logs from your program will appear here!")

    storage = resp.NewStorage()
    lists = make(map[string]*list.List)

    ReplInfo = &ReplicationInfo{
        MasterReplId:     "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb",
        MasterReplOffset: 0,
        ReplicaOffset:    0,
    }

    port := flag.Int("port", 6379, "port number to listen on")
    flag.StringVar(&ReplInfo.ReplicaOf, "replicaof", "", "replicaof master host and port")
    flag.StringVar(&config.Dir, "dir", "", "directory for RDB file")
    flag.StringVar(&config.Dbfilename, "dbfilename", "", "RDB filename")
    flag.Parse()

    if err := LoadRDBFile(); err != nil {
        fmt.Println("Failed to load RDB file:", err)
    }

    address := fmt.Sprintf("0.0.0.0:%d", *port)
    l, err := net.Listen("tcp", address)
    if err != nil {
        fmt.Println("Failed to bind to port", *port)
        os.Exit(1)
    }

    go func() {
        for {
            conn, err := l.Accept()
            if err != nil {
                fmt.Println("Error accepting connection:", err)
                continue
            }
            go handleConnection(conn)
        }
    }()

    if ReplInfo.ReplicaOf != "" {
        HandleHandShake()
    }

    select {}
}
