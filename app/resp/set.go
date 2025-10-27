package resp

import (
	"net"
	"strings"
	"time"
	"strconv"
)

func HandleSetCommand(conn net.Conn, args []Value, storage *Storage) {
	if IsInTransaction(conn) {
		state := getConnectionState(conn)
		state.CommandQueue = append(state.CommandQueue, QueuedCommand{
			Command: "SET",
			Args:    args,
			Storage: storage,
			Conn:    conn,
		})
		if conn != nil {
			conn.Write([]byte("+QUEUED\r\n"))
		}
		return
	}
	
	if len(args) == 3 {
		key := args[1].Bulk
		value := args[2].Bulk

		storage.Set(key, value)

		if conn != nil {
			conn.Write([]byte("+OK\r\n"))
		}
	} else if len(args) == 5 {
		key := args[1].Bulk
		value := args[2].Bulk

		expiryType := strings.ToUpper(args[3].Bulk)
		expiryValue, err := strconv.Atoi(args[4].Bulk)
		if err != nil || expiryValue <= 0 {
			if conn != nil {
				conn.Write([]byte("-ERR invalid expire time\r\n"))
			}
			return
		}

		switch expiryType {
		case "EX":
			duration := time.Duration(expiryValue) * time.Second
			storage.SetWithExpiration(key, value, duration)
		case "PX":
			duration := time.Duration(expiryValue) * time.Millisecond
			storage.SetWithExpiration(key, value, duration)
		default:
			if conn != nil {
				conn.Write([]byte("-ERR syntax error\r\n"))
			}
			return
		}

		if conn != nil {
			conn.Write([]byte("+OK\r\n"))
		}
	} else {
		if conn != nil {
			conn.Write([]byte("-ERR wrong number of arguments for 'set' command\r\n"))
		}
	}
}
