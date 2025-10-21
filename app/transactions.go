package main

import (
	"strings"
	"net"
	"fmt"
	"github.com/codecrafters-io/redis-starter-go/app/resp"
)

func HandleInfoReplicationCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
	if len(args) != 2 || strings.ToLower(args[1].Bulk) != "replication" {
		conn.Write([]byte("-ERR unsupported INFO sections\r\n"))
	}

	role := "master"
    if replicaof != "" {
        role = "slave"
    }

	str := fmt.Sprintf("role:%s\r\n", role)
	response := fmt.Sprintf("$%d\r\n%s\r\n", len(str), str)
    conn.Write([]byte(response))
}