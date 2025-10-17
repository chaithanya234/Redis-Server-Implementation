package main

import (
	"net"
	"container/list"
	"fmt"
	"github.com/codecrafters-io/redis-starter-go/app/resp"
)

type Stream struct {
	Data map[string]*StreamItem
}

type StreamItem struct {
	Value     interface{}
}

type VectorSet struct {
}


func (s *Stream) setStream(streams []resp.Value) {
    if s.Data == nil {
        s.Data = make(map[string]*StreamItem)
    }
    
    for i := 0; i < len(streams) - 1; i += 2 {
        if i + 1 < len(streams) {
            key := streams[i].Bulk
            value := streams[i + 1].Bulk
            s.Data[key] = &StreamItem{
                Value: value,
            }
        }
    }
}

func HandleXaddCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
    if len(args) < 5 {  
        conn.Write([]byte("-ERR wrong number of arguments for 'xadd' command\r\n"))
        return
    }

    key := args[1].Bulk
    streamId := args[2].Bulk
    streams := args[3:]  

    stream := &Stream{}
    stream.setStream(streams)

    storage.Data[key] = &resp.StorageItem{
        Value: stream,
    }
	
    response := fmt.Sprintf("$%d\r\n%s\r\n", len(streamId), streamId)
    conn.Write([]byte(response))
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

	case *Stream: 
		response := "+stream\r\n"
		conn.Write([]byte(response))

	case *VectorSet: 
		response := "+vectorset\r\n"
		conn.Write([]byte(response))

	default:
		response := "+unknown\r\n"
		conn.Write([]byte(response))
	}
}

