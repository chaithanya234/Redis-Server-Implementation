package main

import (
    "fmt"
    "net"
    "strconv"

    "github.com/codecrafters-io/redis-starter-go/app/resp"
)

const (
    MaxLatitude  = 85.05112878
    MinLatitude  = -85.05112878
    MaxLongitude = 180.0
    MinLongitude = -180.0
)

func validateCoordinates(longitude, latitude float64) error {
    if longitude < MinLongitude || longitude > MaxLongitude {
        return fmt.Errorf("invalid longitude")
    }
    if latitude < MinLatitude || latitude > MaxLatitude {
        return fmt.Errorf("invalid latitude")
    }
    return nil
}

func geohashEncode(longitude, latitude float64) uint64 {
    lonNormalized := (longitude - MinLongitude) / (MaxLongitude - MinLongitude)
    latNormalized := (latitude - MinLatitude) / (MaxLatitude - MinLatitude)
    
    lonBits := uint64(lonNormalized * float64(uint64(1)<<26))
    latBits := uint64(latNormalized * float64(uint64(1)<<26))
    
    
    var geohash uint64
    for i := uint(0); i < 26; i++ {
        geohash |= ((lonBits >> i) & 1) << (i * 2)
        geohash |= ((latBits >> i) & 1) << (i*2 + 1)
    }
    
    return geohash
}

func HandleGeoaddCommand(conn net.Conn, args []resp.Value) {
    if len(args) < 5 {
        conn.Write([]byte("-ERR wrong number of arguments for 'geoadd' command\r\n"))
        return
    }

    if (len(args)-2)%3 != 0 {
        conn.Write([]byte("-ERR syntax error\r\n"))
        return
    }

    key := args[1].Bulk
    zset := getSortedSet(key)

    zset.mu.Lock()
    defer zset.mu.Unlock()

    addedCount := 0

    for i := 2; i < len(args); i += 3 {
        longitudeStr := args[i].Bulk
        latitudeStr := args[i+1].Bulk
        member := args[i+2].Bulk

        longitude, err := strconv.ParseFloat(longitudeStr, 64)
        if err != nil {
            conn.Write([]byte("-ERR value is not a valid float\r\n"))
            return
        }

        latitude, err := strconv.ParseFloat(latitudeStr, 64)
        if err != nil {
            conn.Write([]byte("-ERR value is not a valid float\r\n"))
            return
        }

        if err := validateCoordinates(longitude, latitude); err != nil {
            errorMsg := fmt.Sprintf("-ERR invalid longitude,latitude pair %.6f,%.6f\r\n", longitude, latitude)
            conn.Write([]byte(errorMsg))
            return
        }

        geohashScore := geohashEncode(longitude, latitude)
        score := float64(geohashScore)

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
