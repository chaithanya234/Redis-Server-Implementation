package main

import (
	"bufio"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"strings"

	"github.com/codecrafters-io/redis-starter-go/app/resp"
)

func HandleInfoReplicationCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
	if len(args) != 2 || strings.ToLower(args[1].Bulk) != "replication" {
		conn.Write([]byte("-ERR unsupported INFO sections\r\n"))
		return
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
			if len(parts) != 2 {
				return
			}
			host, hostPort := parts[0], parts[1]
			addr := fmt.Sprintf("%s:%s", host, hostPort)
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				return
			}
			defer conn.Close()
			reader := bufio.NewReader(conn)

			conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
			reader.ReadString('\n')

			conn.Write([]byte("*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n6380\r\n"))
			reader.ReadString('\n')

			conn.Write([]byte("*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n"))
			reader.ReadString('\n')


			conn.Write([]byte("*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n"))
			reader.ReadString('\n')

			rdbLenLine, err := reader.ReadString('\n')
            if err != nil {
                fmt.Println("Failed to read RDB length:", err)
                return
            }
            
            var rdbLen int
            fmt.Sscanf(rdbLenLine, "$%d", &rdbLen)
            
            rdbData := make([]byte, rdbLen)
            _, err = io.ReadFull(reader, rdbData)
            if err != nil {
                fmt.Println("Failed to read RDB data:", err)
                return
            }
			fmt.Println("Handshake completed, now listening for commands from master")
            
            handleReplicaCommands(conn)
		}()
	}
}

func HandleReplConfCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
	if len(args) < 2 {
		conn.Write([]byte("-ERR unsupported REPLCONF sections\r\n"))
		return
	}
	subCommand := strings.ToUpper(args[1].Bulk)
	if subCommand == "GETACK" {
		response := fmt.Sprintf("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$%d\r\n%d\r\n", 
            len(fmt.Sprintf("%d", ReplInfo.MasterReplOffset)), 
            ReplInfo.MasterReplOffset)
        conn.Write([]byte(response))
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
}

func getEmptyRdbFileBytes() []byte {
	data := "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog=="
	decoded, _ := base64.StdEncoding.DecodeString(data)
	return decoded
}

func HandleWaitCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
	if len(args) != 3 {
		conn.Write([]byte("-ERR wrong number of arguments for 'wait' command\r\n"))
		return
	}

	replicaConnsMu.Lock()
    numReplicas := len(replicaConns)
    replicaConnsMu.Unlock()
    
    conn.Write([]byte(fmt.Sprintf(":%d\r\n", numReplicas)))
}
