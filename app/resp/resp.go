package resp

import (
    "bufio"
    "fmt"
    "strconv"
)

const (
    STRING = '+'
    ERROR = '-'
    INTEGER = ':'
    BULK = '$'
    ARRAY = '*'
)

type Value struct {
    Typ   string
    Str   string
    Num   int
    Bulk  string
    Array []Value
}

type Resp struct {
    reader *bufio.Reader
}

func NewResp(reader *bufio.Reader) *Resp {
    return &Resp{
        reader: reader,
    }
}

func (r *Resp) readLine() (line []byte, n int, err error) {
    for {
        b, err := r.reader.ReadByte()
        if err != nil {
            return nil, 0, err
        }
        n += 1
        line = append(line, b)
        if len(line) >= 2 && line[len(line)-2] == '\r' {
            break
        }
    }
    return line[:len(line)-2], n, nil
}

func (r *Resp) readInteger() (x int, n int, err error) {
    line, n, err := r.readLine()
    if err != nil {
        return 0, 0, err
    }

    i64, err := strconv.ParseInt(string(line), 10, 64)
    if err != nil {
        return 0, n, err
    }

    return int(i64), n, nil
}

func (r *Resp) readArray() (Value, error) {
    v := Value{}
    v.Typ = "array"

    length, _, err := r.readInteger()
    if err != nil {
        return v, err
    }

    v.Array = make([]Value, length)
    for i := 0; i < length; i++ {
        val, err := r.Read()
        if err != nil {
            return v, err
        }
        v.Array[i] = val
    }
    return v, nil
}

func (r *Resp) readBulk() (Value, error) {
    v := Value{}
    v.Typ = "bulk"

    length, _, err := r.readInteger()
    if err != nil {
        return v, err
    }

    bulk := make([]byte, length)
    r.reader.Read(bulk)
    v.Bulk = string(bulk)

    r.readLine()

    return v, nil
}

func (r *Resp) Read() (Value, error) {
    _type, err := r.reader.ReadByte()
    if err != nil {
        return Value{}, err
    }

    switch _type {
    case ARRAY: 
        return r.readArray()
    case BULK:
        return r.readBulk()
    default:
        fmt.Printf("Unknown type: %v", string(_type))
        return Value{}, nil
    }
}
