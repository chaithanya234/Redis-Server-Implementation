package main

import (
	"net"
	"container/list"
	"github.com/codecrafters-io/redis-starter-go/app/resp"
)

type StreamType struct {
}

type VectorSetType struct {
}


func HandleTypeCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
	if len(args) != 2 {
        conn.Write([]byte("-ERR wrong number of arguments for 'rpush' command\r\n"))
        return
    }

	key := args[1].Bulk
	item, exists := storage.Data[key]
    if !exists {
        response := "+none\r\n"
		conn.Write([]byte(response))
		return
    }
	
	switch item.Value.(type) {
	case string:
		response := "+string\r\n"
		conn.Write([]byte(response))

	case *list.List:
		response := "+list\r\n"
		conn.Write([]byte(response))

	case map[string]struct{}: 
		response := "+set\r\n"
		conn.Write([]byte(response))

	case map[string]float64: 
		response := "+zset\r\n"
		conn.Write([]byte(response))

	case map[string]string: 
		response := "+hash\r\n"
		conn.Write([]byte(response))

	case StreamType: 
		response := "+stream\r\n"
		conn.Write([]byte(response))

	case VectorSetType: 
		response := "+vectorset\r\n"
		conn.Write([]byte(response))

	default:
		response := "+unknown\r\n"
		conn.Write([]byte(response))
	}
}