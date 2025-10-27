package main

import (
	"strings"
	"net"
	"fmt"
	"bufio"
    "encoding/base64"
    "sync"
	"github.com/codecrafters-io/redis-starter-go/app/resp"
)

type ReplicationInfo struct {
    ReplicaOf         string 
    MasterReplId      string
    MasterReplOffset  int
}

var ReplInfo *ReplicationInfo

var (
    replicaConnsMu sync.Mutex
    replicaConns   []net.Conn
)

func AddReplicaConn(conn net.Conn) {
    replicaConnsMu.Lock()
    defer replicaConnsMu.Unlock()
    replicaConns = append(replicaConns, conn)
}

func RemoveReplicaConn(conn net.Conn) {
    replicaConnsMu.Lock()
    defer replicaConnsMu.Unlock()
    for i, c := range replicaConns {
        if c == conn {
            replicaConns = append(replicaConns[:i], replicaConns[i+1:]...)
            c.Close()
            break
        }
    }
}

func HandleInfoReplicationCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
	if len(args) != 2 || strings.ToLower(args[1].Bulk) != "replication" {
		conn.Write([]byte("-ERR unsupported INFO sections\r\n"))
	}

	role := "master"
    if ReplInfo.ReplicaOf != "" {
        role = "slave"
    }

    info := fmt.Sprintf("role:%s\r\nmaster_replid:%s\r\nmaster_repl_offset:%d\r\n", role, ReplInfo.MasterReplId, ReplInfo.MasterReplOffset)
    response := fmt.Sprintf("$%d\r\n%s\r\n", len(info), info)
    conn.Write([]byte(response))
}

func HandleHandShake() {
	if ReplInfo.ReplicaOf != "" {
        go func() {
            parts := strings.Split(ReplInfo.ReplicaOf, " ")
            if len(parts) == 2 {
                host, hostPort := parts[0], parts[1]
                addr := fmt.Sprintf("%s:%s", host, hostPort)
                conn, err := net.Dial("tcp", addr)
                if err != nil {
                    return
                }
                defer conn.Close()
                reader := bufio.NewReader(conn)

                conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
                ok, _ := reader.ReadString('\n')
                if ok != "+OK\r\n"{}
                conn.Write([]byte("*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n6380\r\n"))
                _, _ = reader.ReadString('\n')
                
                conn.Write([]byte("*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n"))
                _, _ = reader.ReadString('\n')

                conn.Write([]byte("*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n"))
                _, _ = reader.ReadString('\n')
            }
        }()
    }
}

func HandleReplConfCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
	if len(args) != 3 {
		conn.Write([]byte("-ERR unsupported REPLCONF sections\r\n"))	
		return
	}

	conn.Write([]byte("+OK\r\n"))
}

func HandlePsyncCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
    response := fmt.Sprintf("+FULLRESYNC %s 0\r\n", ReplInfo.MasterReplId)
    conn.Write([]byte(response))

    fileBytes := getEmptyRdbFileBytes()
    header := fmt.Sprintf("$%d\r\n", len(fileBytes))
    conn.Write([]byte(header))
    conn.Write(fileBytes)

    AddReplicaConn(conn)
}

func getEmptyRdbFileBytes() []byte {
    data := "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog=="
    decoded, _ := base64.StdEncoding.DecodeString(data)
    return decoded
}

func PropagateToReplicas(cmd []resp.Value) {
    replicaConnsMu.Lock()
    defer replicaConnsMu.Unlock()
    for _, c := range replicaConns {
        var b strings.Builder
        b.WriteString(fmt.Sprintf("*%d\r\n", len(cmd)))
        for _, val := range cmd {
            s := val.Bulk
            b.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(s), s))
        }
        c.Write([]byte(b.String()))
    }
}