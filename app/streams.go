package main

import (
	"net"
	"container/list"
	"fmt"
	"strconv"
	"strings"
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

var PrevMilliSec int = -1
var PrevSeqNum int = -1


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

func handleStreamId(streamId string, conn net.Conn) bool {
	fmt.Println(streamId)
	if streamId == "0-0" {
		conn.Write([]byte("-ERR The ID specified in XADD must be greater than 0-0\r\n"))
		return false
	}
	parts := strings.Split(streamId, "-")
	if len(parts) != 2 {
        conn.Write([]byte("-ERR Invalid stream ID format\r\n"))
        return false
    }
    
    milliSecondsTime := parts[0]
    sequenceNumber := parts[1]

    milliSec, err1 := strconv.Atoi(milliSecondsTime)
    seqNum, err2 := strconv.Atoi(sequenceNumber)
    
    if err1 != nil || err2 != nil {
        conn.Write([]byte("-ERR Invalid stream ID format\r\n"))
        return false
    }

    if (milliSec < PrevMilliSec) || 
       (milliSec == PrevMilliSec && seqNum <= PrevSeqNum) {
        conn.Write([]byte("-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n"))
        return false
    }

    PrevMilliSec = milliSec
    PrevSeqNum = seqNum
    
    return true
}

func HandleXaddCommand(conn net.Conn, args []resp.Value, storage *resp.Storage) {
    if len(args) < 5 {  
        conn.Write([]byte("-ERR wrong number of arguments for 'xadd' command\r\n"))
        return
    }

    key := args[1].Bulk
    streamId := args[2].Bulk
    streams := args[3:]  

	if !handleStreamId(streamId, conn) {
		return
	}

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

