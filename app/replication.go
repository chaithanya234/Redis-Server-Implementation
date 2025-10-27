package main

import (
	"strings"
	"net"
	"fmt"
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