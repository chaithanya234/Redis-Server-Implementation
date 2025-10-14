package main

import (
	"fmt"
	"net"
	"os"
	"bufio"
)

// Ensures gofmt doesn't remove the "net" and "os" imports in stage 1 (feel free to remove this!)
var _ = net.Listen
var _ = os.Exit

func main() {
	fmt.Println("Logs from your program will appear here!")

	
	l, err := net.Listen("tcp", "0.0.0.0:6379")
	if err != nil {
		fmt.Println("Failed to bind to port 6379")
		os.Exit(1)
	}
	conn, err := l.Accept()
	if err != nil {
		fmt.Println("Error accepting connection: ", err.Error())
		os.Exit(1)
	}
	defer conn.Close()

	reader := bufio.NewReader(conn)

	for {
		_, readErr := reader.ReadString('\n')
		if readErr != nil {
			fmt.Printf("Connection closed: %v\n", readErr)
            break 
		}
	 
		_, writeErr := conn.Write([]byte("+PONG\r\n"))
		if err != nil {
			fmt.Printf("Write error: %v\n", writeErr)
            break
		}
	}
	conn.Write([]byte("+PONG\r\n"))

}
