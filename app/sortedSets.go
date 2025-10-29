package main

import (
    "fmt"
    "math/rand"
    "net"
    "strconv"
    "strings"
    "sync"

    "github.com/codecrafters-io/redis-starter-go/app/resp"
)

const (
    MaxLevel    = 32
    Probability = 0.25
)

type SkipListNode struct {
    Member  string
    Score   float64
    Forward []*SkipListNode
}

type SkipList struct {
    Header *SkipListNode
    Level  int
    Length int
}

type SortedSet struct {
    Dict     map[string]float64
    SkipList *SkipList
    mu       sync.RWMutex
}

var (
    sortedSets   map[string]*SortedSet
    sortedSetsMu sync.RWMutex
)

func init() {
    sortedSets = make(map[string]*SortedSet)
}

func NewSkipList() *SkipList {
    header := &SkipListNode{
        Forward: make([]*SkipListNode, MaxLevel),
    }
    return &SkipList{
        Header: header,
        Level:  1,
        Length: 0,
    }
}

func randomLevel() int {
    level := 1
    for rand.Float64() < Probability && level < MaxLevel {
        level++
    }
    return level
}

func (sl *SkipList) Insert(member string, score float64) {
    update := make([]*SkipListNode, MaxLevel)
    current := sl.Header

    for i := sl.Level - 1; i >= 0; i-- {
        for current.Forward[i] != nil &&
            (current.Forward[i].Score < score ||
                (current.Forward[i].Score == score && current.Forward[i].Member < member)) {
            current = current.Forward[i]
        }
        update[i] = current
    }

    level := randomLevel()
    if level > sl.Level {
        for i := sl.Level; i < level; i++ {
            update[i] = sl.Header
        }
        sl.Level = level
    }

    newNode := &SkipListNode{
        Member:  member,
        Score:   score,
        Forward: make([]*SkipListNode, level),
    }

    for i := 0; i < level; i++ {
        newNode.Forward[i] = update[i].Forward[i]
        update[i].Forward[i] = newNode
    }

    sl.Length++
}

func (sl *SkipList) Delete(member string, score float64) bool {
    update := make([]*SkipListNode, MaxLevel)
    current := sl.Header

    for i := sl.Level - 1; i >= 0; i-- {
        for current.Forward[i] != nil &&
            (current.Forward[i].Score < score ||
                (current.Forward[i].Score == score && current.Forward[i].Member < member)) {
            current = current.Forward[i]
        }
        update[i] = current
    }

    current = current.Forward[0]
    if current != nil && current.Score == score && current.Member == member {
        for i := 0; i < sl.Level; i++ {
            if update[i].Forward[i] != current {
                break
            }
            update[i].Forward[i] = current.Forward[i]
        }

        for sl.Level > 1 && sl.Header.Forward[sl.Level-1] == nil {
            sl.Level--
        }

        sl.Length--
        return true
    }

    return false
}

func NewSortedSet() *SortedSet {
    return &SortedSet{
        Dict:     make(map[string]float64),
        SkipList: NewSkipList(),
    }
}

func getSortedSet(key string) *SortedSet {
    sortedSetsMu.Lock()
    defer sortedSetsMu.Unlock()

    if zset, exists := sortedSets[key]; exists {
        return zset
    }

    zset := NewSortedSet()
    sortedSets[key] = zset
    return zset
}

func HandleZaddCommand(conn net.Conn, args []resp.Value) {
    if len(args) < 4 {
        conn.Write([]byte("-ERR wrong number of arguments for 'zadd' command\r\n"))
        return
    }

    if (len(args)-2)%2 != 0 {
        conn.Write([]byte("-ERR syntax error\r\n"))
        return
    }

    key := args[1].Bulk
    zset := getSortedSet(key)

    zset.mu.Lock()
    defer zset.mu.Unlock()

    addedCount := 0

    for i := 2; i < len(args); i += 2 {
        scoreStr := args[i].Bulk
        member := args[i+1].Bulk

        score, err := strconv.ParseFloat(scoreStr, 64)
        if err != nil {
            conn.Write([]byte("-ERR value is not a valid float\r\n"))
            return
        }

        if existingScore, exists := zset.Dict[member]; exists {
            if existingScore != score {
                zset.SkipList.Delete(member, existingScore)
                zset.SkipList.Insert(member, score)
                zset.Dict[member] = score
            }
        } else {
            zset.SkipList.Insert(member, score)
            zset.Dict[member] = score
            addedCount++
        }
    }

    response := fmt.Sprintf(":%d\r\n", addedCount)
    conn.Write([]byte(response))
}

func HandleZrangeCommand(conn net.Conn, args []resp.Value) {
    if len(args) < 4 {
        conn.Write([]byte("-ERR wrong number of arguments for 'zrange' command\r\n"))
        return
    }

    key := args[1].Bulk
    startStr := args[2].Bulk
    stopStr := args[3].Bulk

    start, err := strconv.Atoi(startStr)
    if err != nil {
        conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
        return
    }

    stop, err := strconv.Atoi(stopStr)
    if err != nil {
        conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
        return
    }

    sortedSetsMu.RLock()
    zset, exists := sortedSets[key]
    sortedSetsMu.RUnlock()

    if !exists {
        conn.Write([]byte("*0\r\n"))
        return
    }

    zset.mu.RLock()
    defer zset.mu.RUnlock()

    members := make([]string, 0)
    current := zset.SkipList.Header.Forward[0]

    for current != nil {
        members = append(members, current.Member)
        current = current.Forward[0]
    }

    length := len(members)
    if length == 0 {
        conn.Write([]byte("*0\r\n"))
        return
    }

    if start < 0 {
        start = length + start
    }
    if stop < 0 {
        stop = length + stop
    }

    if start < 0 {
        start = 0
    }
    if stop >= length {
        stop = length - 1
    }

    if start > stop || start >= length {
        conn.Write([]byte("*0\r\n"))
        return
    }

    result := members[start : stop+1]

    var b strings.Builder
    b.WriteString(fmt.Sprintf("*%d\r\n", len(result)))
    for _, member := range result {
        b.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(member), member))
    }

    conn.Write([]byte(b.String()))
}

func HandleZcardCommand(conn net.Conn, args []resp.Value) {
    if len(args) != 2 {
        conn.Write([]byte("-ERR wrong number of arguments for 'zcard' command\r\n"))
        return
    }

    key := args[1].Bulk

    sortedSetsMu.RLock()
    zset, exists := sortedSets[key]
    sortedSetsMu.RUnlock()

    if !exists {
        conn.Write([]byte(":0\r\n"))
        return
    }

    zset.mu.RLock()
    count := len(zset.Dict)
    zset.mu.RUnlock()

    response := fmt.Sprintf(":%d\r\n", count)
    conn.Write([]byte(response))
}

func HandleZremCommand(conn net.Conn, args []resp.Value) {
    if len(args) < 3 {
        conn.Write([]byte("-ERR wrong number of arguments for 'zrem' command\r\n"))
        return
    }

    key := args[1].Bulk

    sortedSetsMu.RLock()
    zset, exists := sortedSets[key]
    sortedSetsMu.RUnlock()

    if !exists {
        conn.Write([]byte(":0\r\n"))
        return
    }

    zset.mu.Lock()
    defer zset.mu.Unlock()

    removedCount := 0

    for i := 2; i < len(args); i++ {
        member := args[i].Bulk

        if score, exists := zset.Dict[member]; exists {
            zset.SkipList.Delete(member, score)
            delete(zset.Dict, member)
            removedCount++
        }
    }

    response := fmt.Sprintf(":%d\r\n", removedCount)
    conn.Write([]byte(response))
}

func HandleZrankCommand(conn net.Conn, args []resp.Value) {
    if len(args) != 3 {
        conn.Write([]byte("-ERR wrong number of arguments for 'zrank' command\r\n"))
        return
    }

    key := args[1].Bulk
    member := args[2].Bulk

    sortedSetsMu.RLock()
    zset, exists := sortedSets[key]
    sortedSetsMu.RUnlock()

    if !exists {
        conn.Write([]byte("$-1\r\n"))
        return
    }

    zset.mu.RLock()
    defer zset.mu.RUnlock()

    _, memberExists := zset.Dict[member]
    if !memberExists {
        conn.Write([]byte("$-1\r\n"))
        return
    }

    rank := 0
    current := zset.SkipList.Header.Forward[0]

    for current != nil {
        if current.Member == member {
            response := fmt.Sprintf(":%d\r\n", rank)
            conn.Write([]byte(response))
            return
        }
        rank++
        current = current.Forward[0]
    }

    conn.Write([]byte("$-1\r\n"))
}

func HandleZscoreCommand(conn net.Conn, args []resp.Value) {
    if len(args) != 3 {
        conn.Write([]byte("-ERR wrong number of arguments for 'zscore' command\r\n"))
        return
    }

    key := args[1].Bulk
    member := args[2].Bulk

    sortedSetsMu.RLock()
    zset, exists := sortedSets[key]
    sortedSetsMu.RUnlock()

    if !exists {
        conn.Write([]byte("$-1\r\n"))
        return
    }

    zset.mu.RLock()
    score, memberExists := zset.Dict[member]
    zset.mu.RUnlock()

    if !memberExists {
        conn.Write([]byte("$-1\r\n"))
        return
    }

    scoreStr := strconv.FormatFloat(score, 'f', -1, 64)
    response := fmt.Sprintf("$%d\r\n%s\r\n", len(scoreStr), scoreStr)
    conn.Write([]byte(response))
}
