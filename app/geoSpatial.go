package main

import (
    "fmt"
    "math"
    "net"
    "strconv"
    "strings"

    "github.com/codecrafters-io/redis-starter-go/app/resp"
)

const (
    MaxLatitude  = 85.05112878
    MinLatitude  = -85.05112878
    MaxLongitude = 180.0
    MinLongitude = -180.0
    EarthRadius  = 6372797.560856 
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

func geohashDecode(geohash uint64) (float64, float64) {
    lonBits, latBits := deinterleaveBits(geohash)
    longitude := decodeCoordinate(lonBits, MinLongitude, MaxLongitude, 26)
    latitude := decodeCoordinate(latBits, MinLatitude, MaxLatitude, 26)
    return longitude, latitude
}

func deinterleaveBits(geohash uint64) (uint64, uint64) {
    var lonBits, latBits uint64
    
    for i := uint(0); i < 26; i++ {
        lonBits |= ((geohash >> (51 - i*2)) & 1) << (25 - i)
        latBits |= ((geohash >> (50 - i*2)) & 1) << (25 - i)
    }
    
    return lonBits, latBits
}

func decodeCoordinate(bits uint64, min, max float64, numBits int) float64 {
    for i := 0; i < numBits; i++ {
        mid := (min + max) / 2.0
        if (bits>>(uint(numBits-1-i)))&1 == 1 {
            min = mid
        } else {
            max = mid
        }
    }
    
    return (min + max) / 2.0
}

func haversineDistance(lon1, lat1, lon2, lat2 float64) float64 {
    lat1Rad := lat1 * math.Pi / 180.0
    lat2Rad := lat2 * math.Pi / 180.0
    lon1Rad := lon1 * math.Pi / 180.0
    lon2Rad := lon2 * math.Pi / 180.0
    
    dLat := lat2Rad - lat1Rad
    dLon := lon2Rad - lon1Rad
    
    a := math.Sin(dLat/2)*math.Sin(dLat/2) +
        math.Cos(lat1Rad)*math.Cos(lat2Rad)*
            math.Sin(dLon/2)*math.Sin(dLon/2)
    
    c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
    
    return EarthRadius * c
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

func HandleGeoposCommand(conn net.Conn, args []resp.Value) {
    if len(args) < 3 {
        conn.Write([]byte("-ERR wrong number of arguments for 'geopos' command\r\n"))
        return
    }

    key := args[1].Bulk

    sortedSetsMu.RLock()
    zset, exists := sortedSets[key]
    sortedSetsMu.RUnlock()

    var b strings.Builder
    b.WriteString(fmt.Sprintf("*%d\r\n", len(args)-2))

    for i := 2; i < len(args); i++ {
        member := args[i].Bulk

        if !exists {
            b.WriteString("*-1\r\n")
            continue
        }

        zset.mu.RLock()
        score, memberExists := zset.Dict[member]
        zset.mu.RUnlock()

        if !memberExists {
            b.WriteString("*-1\r\n")
            continue
        }

        longitude, latitude := geohashDecode(uint64(score))
        lonStr := strconv.FormatFloat(longitude, 'f', -1, 64)
        latStr := strconv.FormatFloat(latitude, 'f', -1, 64)

        b.WriteString(fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",
            len(lonStr), lonStr, len(latStr), latStr))
    }

    conn.Write([]byte(b.String()))
}

func HandleGeodistCommand(conn net.Conn, args []resp.Value) {
    if len(args) < 4 {
        conn.Write([]byte("-ERR wrong number of arguments for 'geodist' command\r\n"))
        return
    }

    key := args[1].Bulk
    member1 := args[2].Bulk
    member2 := args[3].Bulk

    unit := "m"
    if len(args) >= 5 {
        unit = strings.ToLower(args[4].Bulk)
    }

    sortedSetsMu.RLock()
    zset, exists := sortedSets[key]
    sortedSetsMu.RUnlock()

    if !exists {
        conn.Write([]byte("$-1\r\n"))
        return
    }

    zset.mu.RLock()
    score1, exists1 := zset.Dict[member1]
    score2, exists2 := zset.Dict[member2]
    zset.mu.RUnlock()

    if !exists1 || !exists2 {
        conn.Write([]byte("$-1\r\n"))
        return
    }

    lon1, lat1 := geohashDecode(uint64(score1))
    lon2, lat2 := geohashDecode(uint64(score2))

    distance := haversineDistance(lon1, lat1, lon2, lat2)

    switch unit {
    case "km":
        distance /= 1000.0
    case "mi":
        distance /= 1609.34
    case "ft":
        distance *= 3.28084
    }

    distStr := strconv.FormatFloat(distance, 'f', 4, 64)
    response := fmt.Sprintf("$%d\r\n%s\r\n", len(distStr), distStr)
    conn.Write([]byte(response))
}

func HandleGeosearchCommand(conn net.Conn, args []resp.Value) {
    if len(args) < 6 {
        conn.Write([]byte("-ERR wrong number of arguments for 'geosearch' command\r\n"))
        return
    }

    key := args[1].Bulk

    var centerLon, centerLat, radius float64
    var unit string

    i := 2
    for i < len(args) {
        option := strings.ToUpper(args[i].Bulk)

        switch option {
        case "FROMLONLAT":
            if i+2 >= len(args) {
                conn.Write([]byte("-ERR syntax error\r\n"))
                return
            }
            var err error
            centerLon, err = strconv.ParseFloat(args[i+1].Bulk, 64)
            if err != nil {
                conn.Write([]byte("-ERR invalid longitude\r\n"))
                return
            }
            centerLat, err = strconv.ParseFloat(args[i+2].Bulk, 64)
            if err != nil {
                conn.Write([]byte("-ERR invalid latitude\r\n"))
                return
            }
            i += 3

        case "BYRADIUS":
            if i+2 >= len(args) {
                conn.Write([]byte("-ERR syntax error\r\n"))
                return
            }
            var err error
            radius, err = strconv.ParseFloat(args[i+1].Bulk, 64)
            if err != nil {
                conn.Write([]byte("-ERR invalid radius\r\n"))
                return
            }
            unit = strings.ToLower(args[i+2].Bulk)
            i += 3

        default:
            i++
        }
    }

    switch unit {
    case "km":
        radius *= 1000.0
    case "mi":
        radius *= 1609.34
    case "ft":
        radius /= 3.28084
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

    results := make([]string, 0)
    for member, score := range zset.Dict {
        lon, lat := geohashDecode(uint64(score))
        distance := haversineDistance(centerLon, centerLat, lon, lat)

        if distance <= radius {
            results = append(results, member)
        }
    }

    var b strings.Builder
    b.WriteString(fmt.Sprintf("*%d\r\n", len(results)))
    for _, member := range results {
        b.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(member), member))
    }

    conn.Write([]byte(b.String()))
}
