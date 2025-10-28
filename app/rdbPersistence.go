package main

import (
    "encoding/binary"
    "fmt"
    "io"
    "net"
    "os"
    "path/filepath"
    "strings"
    "time"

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

func HandleKeysCommand(conn net.Conn, args []resp.Value) {
    if len(args) != 2 {
        conn.Write([]byte("-ERR wrong number of arguments for 'keys' command\r\n"))
        return
    }

    pattern := args[1].Bulk
    
    if pattern == "*" {
        keys := storage.GetAllKeys()
        
        var b strings.Builder
        b.WriteString(fmt.Sprintf("*%d\r\n", len(keys)))
        for _, key := range keys {
            b.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(key), key))
        }
        
        conn.Write([]byte(b.String()))
    } else {
        conn.Write([]byte("*0\r\n"))
    }
}

func LoadRDBFile() error {
    if config.Dir == "" || config.Dbfilename == "" {
        return nil
    }
    
    filepath := filepath.Join(config.Dir, config.Dbfilename)
    
    file, err := os.Open(filepath)
    if err != nil {
        if os.IsNotExist(err) {
            return nil
        }
        return err
    }
    defer file.Close()
    
    return parseRDB(file)
}

func parseRDB(file *os.File) error {
    header := make([]byte, 9)
    if _, err := io.ReadFull(file, header); err != nil {
        return err
    }
    
    if string(header[:5]) != "REDIS" {
        return fmt.Errorf("invalid RDB file: wrong magic string")
    }
    
    for {
        opcode, err := readByte(file)
        if err != nil {
            return err
        }
        
        switch opcode {
        case 0xFA:
            if err := skipMetadata(file); err != nil {
                return err
            }
        case 0xFE:
            if err := parseDatabase(file); err != nil {
                return err
            }
        case 0xFF:
            return nil
        default:
            return fmt.Errorf("unknown opcode: 0x%X", opcode)
        }
    }
}

func skipMetadata(file *os.File) error {
    if _, err := readString(file); err != nil {
        return err
    }
    if _, err := readString(file); err != nil {
        return err
    }
    return nil
}

func parseDatabase(file *os.File) error {
    if _, err := readLength(file); err != nil {
        return err
    }
    
    opcode, err := readByte(file)
    if err != nil {
        return err
    }
    
    if opcode == 0xFB {
        if _, err := readLength(file); err != nil {
            return err
        }
        if _, err := readLength(file); err != nil {
            return err
        }
    } else {
        return fmt.Errorf("expected hash table size info")
    }
    
    for {
        b, err := readByte(file)
        if err != nil {
            return err
        }
        
        var expireMs int64
        
        switch b {
        case 0xFD:
            expireSec, err := readUint32(file)
            if err != nil {
                return err
            }
            expireMs = int64(expireSec) * 1000
            b, err = readByte(file)
            if err != nil {
                return err
            }
        case 0xFC:
            expireMs, err = readUint64(file)
            if err != nil {
                return err
            }
            b, err = readByte(file)
            if err != nil {
                return err
            }
        case 0xFF:
            return nil
        case 0xFE:
            return nil
        }
        
        valueType := b
        
        key, err := readString(file)
        if err != nil {
            return err
        }
        
        value, err := readValue(file, valueType)
        if err != nil {
            return err
        }
        
        if expireMs > 0 {
            expireTime := time.Unix(0, expireMs*int64(time.Millisecond))
            if time.Now().After(expireTime) {
                continue
            }
            storage.SetWithExpiry(key, value, expireTime)
        } else {
            storage.Set(key, value)
        }
    }
}

func readValue(file *os.File, valueType byte) (string, error) {
    switch valueType {
    case 0x00:
        return readString(file)
    default:
        return "", fmt.Errorf("unsupported value type: 0x%X", valueType)
    }
}

func readByte(file *os.File) (byte, error) {
    b := make([]byte, 1)
    _, err := io.ReadFull(file, b)
    return b[0], err
}

func readLength(file *os.File) (uint64, error) {
    firstByte, err := readByte(file)
    if err != nil {
        return 0, err
    }
    
    switch firstByte >> 6 {
    case 0:
        return uint64(firstByte & 0x3F), nil
    case 1:
        secondByte, err := readByte(file)
        if err != nil {
            return 0, err
        }
        return uint64((uint16(firstByte&0x3F)<<8) | uint16(secondByte)), nil
    case 2:
        switch firstByte {
        case 0x80:
            buf := make([]byte, 4)
            if _, err := io.ReadFull(file, buf); err != nil {
                return 0, err
            }
            return uint64(binary.BigEndian.Uint32(buf)), nil
        case 0x81:
            buf := make([]byte, 8)
            if _, err := io.ReadFull(file, buf); err != nil {
                return 0, err
            }
            return binary.BigEndian.Uint64(buf), nil
        default:
            buf := make([]byte, 4)
            if _, err := io.ReadFull(file, buf); err != nil {
                return 0, err
            }
            return uint64(binary.BigEndian.Uint32(buf)), nil
        }
    case 3:
        return 0, fmt.Errorf("special string encoding not fully supported")
    }
    
    return 0, fmt.Errorf("invalid length encoding")
}

func readString(file *os.File) (string, error) {
    firstByte, err := readByte(file)
    if err != nil {
        return "", err
    }
    
    switch firstByte >> 6 {
    case 3:
        format := firstByte & 0x3F
        switch format {
        case 0:
            b, err := readByte(file)
            if err != nil {
                return "", err
            }
            return fmt.Sprintf("%d", b), nil
        case 1:
            buf := make([]byte, 2)
            if _, err := io.ReadFull(file, buf); err != nil {
                return "", err
            }
            return fmt.Sprintf("%d", binary.LittleEndian.Uint16(buf)), nil
        case 2:
            buf := make([]byte, 4)
            if _, err := io.ReadFull(file, buf); err != nil {
                return "", err
            }
            return fmt.Sprintf("%d", binary.LittleEndian.Uint32(buf)), nil
        default:
            return "", fmt.Errorf("unsupported string format: 0x%X", format)
        }
    case 0:
        length := uint64(firstByte & 0x3F)
        buf := make([]byte, length)
        if _, err := io.ReadFull(file, buf); err != nil {
            return "", err
        }
        return string(buf), nil
    case 1:
        secondByte, err := readByte(file)
        if err != nil {
            return "", err
        }
        length := (uint64(firstByte&0x3F) << 8) | uint64(secondByte)
        buf := make([]byte, length)
        if _, err := io.ReadFull(file, buf); err != nil {
            return "", err
        }
        return string(buf), nil
    case 2:
        switch firstByte {
        case 0x80:
            buf := make([]byte, 4)
            if _, err := io.ReadFull(file, buf); err != nil {
                return "", err
            }
            length := binary.BigEndian.Uint32(buf)
            strBuf := make([]byte, length)
            if _, err := io.ReadFull(file, strBuf); err != nil {
                return "", err
            }
            return string(strBuf), nil
        case 0x81:
            buf := make([]byte, 8)
            if _, err := io.ReadFull(file, buf); err != nil {
                return "", err
            }
            length := binary.BigEndian.Uint64(buf)
            strBuf := make([]byte, length)
            if _, err := io.ReadFull(file, strBuf); err != nil {
                return "", err
            }
            return string(strBuf), nil
        default:
            buf := make([]byte, 4)
            if _, err := io.ReadFull(file, buf); err != nil {
                return "", err
            }
            length := binary.BigEndian.Uint32(buf)
            strBuf := make([]byte, length)
            if _, err := io.ReadFull(file, strBuf); err != nil {
                return "", err
            }
            return string(strBuf), nil
        }
    }
    
    return "", fmt.Errorf("invalid string encoding")
}

func readUint32(file *os.File) (uint32, error) {
    buf := make([]byte, 4)
    if _, err := io.ReadFull(file, buf); err != nil {
        return 0, err
    }
    return binary.LittleEndian.Uint32(buf), nil
}

func readUint64(file *os.File) (int64, error) {
    buf := make([]byte, 8)
    if _, err := io.ReadFull(file, buf); err != nil {
        return 0, err
    }
    return int64(binary.LittleEndian.Uint64(buf)), nil
}
