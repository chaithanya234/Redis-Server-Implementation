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
    lonBits := encodeCoordinate(longitude, MinLongitude, MaxLongitude, 26)
    latBits := encodeCoordinate(latitude, MinLatitude, MaxLatitude, 26)
    
    return interleaveBits(lonBits, latBits)
}

func encodeCoordinate(value, min, max float64, bits int) uint64 {
    var hash uint64
    
    for i := 0; i < bits; i++ {
        mid := (min + max) / 2.0
        if value >= mid {
            hash |= 1 << uint(bits-1-i)
            min = mid
        } else {
            max = mid
        }
    }
    
    return hash
}

func interleaveBits(lonBits, latBits uint64) uint64 {
    var result uint64
    
    for i := uint(0); i < 26; i++ {
        result |= ((lonBits >> (25 - i)) & 1) << (51 - i*2)
        result |= ((latBits >> (25 - i)) & 1) << (50 - i*2)
    }
    
    return result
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
