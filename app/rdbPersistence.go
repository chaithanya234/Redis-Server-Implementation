package main

import (
    "fmt"
    "net"
    "strings"

    "github.com/codecrafters-io/redis-starter-go/app/resp"
)

type Config struct {
    Dir        string
    Dbfilename string
}

func HandleConfigCommand(conn net.Conn, args []resp.Value) {
    if len(args) < 2 {
        conn.Write([]byte("-ERR wrong number of arguments for 'config' command\r\n"))
        return
    }

    subCommand := strings.ToUpper(args[1].Bulk)
    
    if subCommand == "GET" {
        if len(args) != 3 {
            conn.Write([]byte("-ERR wrong number of arguments for 'config|get' command\r\n"))
            return
        }
        
        param := strings.ToLower(args[2].Bulk)
        var response string
        
        switch param {
        case "dir":
            response = fmt.Sprintf("*2\r\n$3\r\ndir\r\n$%d\r\n%s\r\n", len(config.Dir), config.Dir)
        case "dbfilename":
            response = fmt.Sprintf("*2\r\n$10\r\ndbfilename\r\n$%d\r\n%s\r\n", len(config.Dbfilename), config.Dbfilename)
        default:
            response = "*0\r\n"
        }
        
        conn.Write([]byte(response))
    } else {
        conn.Write([]byte("-ERR unknown subcommand for 'config'\r\n"))
    }
}
