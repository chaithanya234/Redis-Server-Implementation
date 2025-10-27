package main

import (
	"strings"
	"net"
	"fmt"
	"bufio"
	"github.com/codecrafters-io/redis-starter-go/app/resp"
)

type ReplicationInfo struct {
    ReplicaOf         string 
    MasterReplId      string
    MasterReplOffset  int
}

var ReplInfo *ReplicationInfo

func HandleInfoReplicationCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
	if len(args) != 2 || strings.ToLower(args[1].Bulk) != "replication" {
		conn.Write([]byte("-ERR unsupported INFO sections\r\n"))
	}

	role := "master"
    if ReplInfo.ReplicaOf != "" {
        role = "slave"
    }

	replId := "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"
    replOffset := 0

    info := fmt.Sprintf("role:%s\r\nmaster_replid:%s\r\nmaster_repl_offset:%d\r\n", role, replId, replOffset)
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
	if len(args) != 3 {
		conn.Write([]byte("-ERR unsupported PSYNC sections\r\n"))	
		return
	}

	replId := "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb" 
	response := fmt.Sprintf("+FULLRESYNC %s 0\r\n", replId)
    conn.Write([]byte(response))
}