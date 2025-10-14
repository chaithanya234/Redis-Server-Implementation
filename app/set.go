package main

import (
	"net"
	"strings"
	"time"
	"strconv"
)

func HandleSetCommand(conn net.Conn, args []Value, storage *Storage) {
    if len(args) == 3 {
        key := args[1].bulk
		value := args[2].bulk
		
		storage.Set(key, value)
		
		response := "+OK\r\n"
		conn.Write([]byte(response))
    } else if len(args) == 5 {
		key := args[1].bulk
		value := args[2].bulk

		expiryType := strings.ToUpper(args[3].bulk)
		expiryValue, err := strconv.Atoi(args[4].bulk)
		if err != nil || expiryValue <= 0 {
            conn.Write([]byte("-ERR invalid expire time\r\n"))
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
            conn.Write([]byte("-ERR syntax error\r\n"))
            return
		}
		response := "+OK\r\n"
		conn.Write([]byte(response))
	} else {
		conn.Write([]byte("-ERR wrong number of arguments for 'set' command\r\n"))
	}   
}

