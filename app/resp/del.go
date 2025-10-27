package resp

import (
    "net"
	"strconv"
)

func HandleDelCommand(conn net.Conn, args []Value, storage *Storage) {
    if len(args) < 2 {
        conn.Write([]byte("-ERR wrong number of arguments for 'del' command\r\n"))
        return
    }

    deleted := 0
    for _, keyValue := range args[1:] {
        key := keyValue.Bulk
        if storage.Delete(key) {
            deleted++
        }
    }

    conn.Write([]byte(":" + strconv.Itoa(deleted) + "\r\n"))
}
