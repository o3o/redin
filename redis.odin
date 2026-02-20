/*
  redis.odin — Redis Client in Odin
  Implements RESP2 (REdis Serialization Protocol v2)

  Quick usage:
      client, err := redis.connect("127.0.0.1", 6379)
      defer redis.close(&client)

      redis.set(&client, "key", "value")
      val, _ := redis.get(&client, "key")
*/

package redis

import "core:fmt"
import "core:net"
import "core:strconv"
import "core:strings"
import "core:bytes"
import "core:mem"

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

Client :: struct {
    socket:  net.TCP_Socket,
    buf:     [dynamic]byte,   // read buffer
    rbuf:    [4096]byte,      // raw buffer for recv
}

// RESP value returned from server
Value_Kind :: enum {
    Simple_String,
    Error,
    Integer,
    Bulk_String,
    Array,
    Null,
}

Value :: struct {
    kind:    Value_Kind,
    str:     string,      // Simple_String, Error, Bulk_String
    integer: i64,         // Integer
    array:   []Value,     // Array
}

Redis_Error :: struct {
    msg: string,
}

// ---------------------------------------------------------------------------
// Connection
// ---------------------------------------------------------------------------

// Connects to a Redis server.
//
// Inputs:
// - host: the hostname or IP address of the Redis server
// - port: the port number of the Redis server
//
// Returns:
// - c: the connected Client struct
// - err: nil on success, error message on failure
connect :: proc(host: string, port: int) -> (c: Client, err: string) {
    addr4, ok4 := net.parse_ip4_address(host)
    if !ok4 {
        err = fmt.tprintf("invalid address: %s", host)
        return
    }
    endpoint := net.Endpoint{
        address = addr4,
        port    = port,
    }
    sock, net_err := net.dial_tcp_from_endpoint(endpoint)
    if net_err != nil {
        err = fmt.tprintf("connection failed: %v", net_err)
        return
    }
    c.socket = sock
    c.buf    = make([dynamic]byte, 0, 4096)
    return c, ""
}

// Closes the Redis connection and frees resources.
//
// Inputs:
// - c: pointer to the Client to close
close :: proc(c: ^Client) {
    net.close(c.socket)
    delete(c.buf)
}

// ---------------------------------------------------------------------------
// RESP Writing
// ---------------------------------------------------------------------------

// Serializes a command as a RESP array of bulk strings
@(private="file")
build_command :: proc(args: []string, allocator := context.temp_allocator) -> string {
    sb := strings.builder_make(allocator)
    fmt.sbprintf(&sb, "*%d\r\n", len(args))
    for arg in args {
        fmt.sbprintf(&sb, "$%d\r\n%s\r\n", len(arg), arg)
    }
    return strings.to_string(sb)
}

@(private="file")
send :: proc(c: ^Client, data: string) -> (ok: bool) {
    raw := transmute([]byte)data
    total := 0
    for total < len(raw) {
        sent, err := net.send_tcp(c.socket, raw[total:])
        if err != nil do return false
        total += sent
    }
    return true
}

// Reads from socket until a line terminated by \r\n is found
@(private="file")
read_line :: proc(c: ^Client) -> (line: string, ok: bool) {
    for {
        // Look for \r\n in the buffer
        for i := 0; i < len(c.buf) - 1; i += 1 {
            if c.buf[i] == '\r' && c.buf[i+1] == '\n' {
                line = strings.clone(string(c.buf[:i]))
                // Remove consumed line from buffer
                copy(c.buf[:], c.buf[i+2:])
                resize(&c.buf, len(c.buf) - (i + 2))
                return line, true
            }
        }
        // Receive more data
        n, err := net.recv_tcp(c.socket, c.rbuf[:])
        if err != nil || n == 0 do return "", false
        append(&c.buf, ..c.rbuf[:n])
    }
}

// Reads exactly n bytes from buffer/socket
@(private="file")
read_n :: proc(c: ^Client, n: int) -> (data: []byte, ok: bool) {
    // Ensure enough data in the buffer
    for len(c.buf) < n + 2 { // +2 for trailing \r\n
        received, err := net.recv_tcp(c.socket, c.rbuf[:])
        if err != nil || received == 0 do return nil, false
        append(&c.buf, ..c.rbuf[:received])
    }
    result := make([]byte, n)
    copy(result, c.buf[:n])
    // Remove data + \r\n from buffer
    copy(c.buf[:], c.buf[n+2:])
    resize(&c.buf, len(c.buf) - (n + 2))
    return result, true
}

// Main RESP parser — recursive for arrays
@(private="file")
read_value :: proc(c: ^Client) -> (v: Value, ok: bool) {
    line, line_ok := read_line(c)
    if !line_ok do return {}, false
    defer delete(line)

    if len(line) == 0 do return {}, false

    switch line[0] {
    case '+': // Simple String
        v.kind = .Simple_String
        v.str  = strings.clone(line[1:])
        return v, true

    case '-': // Error
        v.kind = .Error
        v.str  = strings.clone(line[1:])
        return v, true

    case ':': // Integer
        n, parse_ok := strconv.parse_i64(line[1:])
        if !parse_ok do return {}, false
        v.kind    = .Integer
        v.integer = n
        return v, true

    case '$': // Bulk String
        length, parse_ok := strconv.parse_int(line[1:])
        if !parse_ok do return {}, false
        if length == -1 {
            v.kind = .Null
            return v, true
        }
        data, data_ok := read_n(c, length)
        if !data_ok do return {}, false
        v.kind = .Bulk_String
        v.str  = strings.clone(string(data))
        delete(data)
        return v, true

    case '*': // Array
        count, parse_ok := strconv.parse_int(line[1:])
        if !parse_ok do return {}, false
        if count == -1 {
            v.kind = .Null
            return v, true
        }
        arr := make([]Value, count)
        for i in 0..<count {
            elem, elem_ok := read_value(c)
            if !elem_ok {
                delete(arr)
                return {}, false
            }
            arr[i] = elem
        }
        v.kind  = .Array
        v.array = arr
        return v, true
    }

    return {}, false
}

// ---------------------------------------------------------------------------
// Generic Execution
// ---------------------------------------------------------------------------

// Executes an arbitrary command and returns the raw RESP value.
//
// Inputs:
// - c: pointer to the Client
// - args: command arguments (command name followed by its arguments)
//
// Returns:
// - v: the Value returned by the server
// - err: nil on success, error message on failure
exec :: proc(c: ^Client, args: ..string) -> (v: Value, err: string) {
    cmd := build_command(args)
    if !send(c, cmd) {
        err = "command send error"
        return
    }
    val, ok := read_value(c)
    if !ok {
        err = "response read error"
        return
    }
    if val.kind == .Error {
        err = val.str
        return
    }
    return val, ""
}

// ---------------------------------------------------------------------------
// String Commands
// ---------------------------------------------------------------------------

// Sends a PING command to the Redis server.
//
// Inputs:
// - c: pointer to the Client
//
// Returns:
// - pong: the response from the server (usually "PONG")
// - err: error message if failed, empty string on success
ping :: proc(c: ^Client) -> (pong: string, err: string) {
    v, e := exec(c, "PING")
    if e != "" do return "", e
    return v.str, ""
}

// Sets a key-value pair in Redis.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to set
// - value: the value to set
//
// Returns:
// - ok: true if the operation succeeded
// - err: error message if failed, empty string on success
set :: proc(c: ^Client, key, value: string) -> (ok: bool, err: string) {
    v, e := exec(c, "SET", key, value)
    if e != "" do return false, e
    return v.str == "OK", ""
}

// Sets a key-value pair with an expiration time in seconds.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to set
// - value: the value to set
// - seconds: expiration time in seconds
//
// Returns:
// - ok: true if the operation succeeded
// - err: error message if failed, empty string on success
set_ex :: proc(c: ^Client, key, value: string, seconds: int) -> (ok: bool, err: string) {
    v, e := exec(c, "SET", key, value, "EX", fmt.tprintf("%d", seconds))
    if e != "" do return false, e
    if v.kind == .Null do return false, ""   // NX/XX not satisfied
    return v.str == "OK", ""
}

// Sets a key-value pair with an expiration time in milliseconds.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to set
// - value: the value to set
// - ms: expiration time in milliseconds
//
// Returns:
// - ok: true if the operation succeeded
// - err: error message if failed, empty string on success
set_px :: proc(c: ^Client, key, value: string, ms: int) -> (ok: bool, err: string) {
    v, e := exec(c, "SET", key, value, "PX", fmt.tprintf("%d", ms))
    if e != "" do return false, e
    if v.kind == .Null do return false, ""
    return v.str == "OK", ""
}

// Sets a key-value pair only if the key does not exist.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to set
// - value: the value to set
//
// Returns:
// - ok: true if the key was set (did not exist)
// - err: error message if failed, empty string on success
set_nx :: proc(c: ^Client, key, value: string) -> (ok: bool, err: string) {
    v, e := exec(c, "SET", key, value, "NX")
    if e != "" do return false, e
    return v.kind != .Null, ""
}

// Gets the value of a key.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to get
//
// Returns:
// - value: the value associated with the key
// - found: true if the key exists
// - err: error message if failed, empty string on success
get :: proc(c: ^Client, key: string) -> (value: string, found: bool, err: string) {
    v, e := exec(c, "GET", key)
    if e != "" do return "", false, e
    if v.kind == .Null do return "", false, ""
    return v.str, true, ""
}

// Sets a key and returns its old value.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to set
// - value: the new value to set
//
// Returns:
// - old: the old value associated with the key
// - found: true if the key existed
// - err: error message if failed, empty string on success
getset :: proc(c: ^Client, key, value: string) -> (old: string, found: bool, err: string) {
    v, e := exec(c, "GETSET", key, value)
    if e != "" do return "", false, e
    if v.kind == .Null do return "", false, ""
    return v.str, true, ""
}

// Gets the values of multiple keys.
//
// Inputs:
// - c: pointer to the Client
// - keys: the keys to get
//
// Returns:
// - values: array of Maybe(string) containing the values
// - err: error message if failed, empty string on success
mget :: proc(c: ^Client, keys: ..string) -> (values: []Maybe(string), err: string) {
    args := make([]string, len(keys) + 1, context.temp_allocator)
    args[0] = "MGET"
    copy(args[1:], keys)
    v, e := exec(c, ..args)
    if e != "" do return nil, e
    values = make([]Maybe(string), len(v.array))
    for elem, i in v.array {
        if elem.kind == .Null {
            values[i] = nil
        } else {
            values[i] = elem.str
        }
    }
    return values, ""
}

// Sets multiple key-value pairs.
//
// Inputs:
// - c: pointer to the Client
// - pairs: alternating key-value pairs
//
// Returns:
// - ok: true if the operation succeeded
// - err: error message if failed, empty string on success
mset :: proc(c: ^Client, pairs: ..string) -> (ok: bool, err: string) {
    // pairs must be alternating key-value pairs
    args := make([]string, len(pairs) + 1, context.temp_allocator)
    args[0] = "MSET"
    copy(args[1:], pairs)
    v, e := exec(c, ..args)
    if e != "" do return false, e
    return v.str == "OK", ""
}

// Appends a value to a key.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to append to
// - value: the value to append
//
// Returns:
// - length: the length of the string after appending
// - err: error message if failed, empty string on success
append_str :: proc(c: ^Client, key, value: string) -> (length: i64, err: string) {
    v, e := exec(c, "APPEND", key, value)
    if e != "" do return 0, e
    return v.integer, ""
}

// Returns the length of a string value.
//
// Inputs:
// - c: pointer to the Client
// - key: the key
//
// Returns:
// - length: the length of the string value
// - err: error message if failed, empty string on success
strlen :: proc(c: ^Client, key: string) -> (length: i64, err: string) {
    v, e := exec(c, "STRLEN", key)
    if e != "" do return 0, e
    return v.integer, ""
}

// ---------------------------------------------------------------------------
// Numeric Commands
// ---------------------------------------------------------------------------

// Increments the value of a key by 1.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to increment
//
// Returns:
// - n: the new value after incrementing
// - err: error message if failed, empty string on success
incr :: proc(c: ^Client, key: string) -> (n: i64, err: string) {
    v, e := exec(c, "INCR", key)
    if e != "" do return 0, e
    return v.integer, ""
}

// Increments the value of a key by a delta.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to increment
// - delta: the amount to increment by
//
// Returns:
// - n: the new value after incrementing
// - err: error message if failed, empty string on success
incrby :: proc(c: ^Client, key: string, delta: i64) -> (n: i64, err: string) {
    v, e := exec(c, "INCRBY", key, fmt.tprintf("%d", delta))
    if e != "" do return 0, e
    return v.integer, ""
}

// Decrements the value of a key by 1.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to decrement
//
// Returns:
// - n: the new value after decrementing
// - err: error message if failed, empty string on success
decr :: proc(c: ^Client, key: string) -> (n: i64, err: string) {
    v, e := exec(c, "DECR", key)
    if e != "" do return 0, e
    return v.integer, ""
}

// Decrements the value of a key by a delta.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to decrement
// - delta: the amount to decrement by
//
// Returns:
// - n: the new value after decrementing
// - err: error message if failed, empty string on success
decrby :: proc(c: ^Client, key: string, delta: i64) -> (n: i64, err: string) {
    v, e := exec(c, "DECRBY", key, fmt.tprintf("%d", delta))
    if e != "" do return 0, e
    return v.integer, ""
}

// ---------------------------------------------------------------------------
// Key Commands
// ---------------------------------------------------------------------------

// Deletes one or more keys.
//
// Inputs:
// - c: pointer to the Client
// - keys: the keys to delete
//
// Returns:
// - count: number of keys that were deleted
// - err: error message if failed, empty string on success
del :: proc(c: ^Client, keys: ..string) -> (count: i64, err: string) {
    args := make([]string, len(keys) + 1, context.temp_allocator)
    args[0] = "DEL"
    copy(args[1:], keys)
    v, e := exec(c, ..args)
    if e != "" do return 0, e
    return v.integer, ""
}

// Checks if one or more keys exist.
//
// Inputs:
// - c: pointer to the Client
// - keys: the keys to check
//
// Returns:
// - count: number of keys that exist
// - err: error message if failed, empty string on success
exists :: proc(c: ^Client, keys: ..string) -> (count: i64, err: string) {
    args := make([]string, len(keys) + 1, context.temp_allocator)
    args[0] = "EXISTS"
    copy(args[1:], keys)
    v, e := exec(c, ..args)
    if e != "" do return 0, e
    return v.integer, ""
}

// Sets a key's time to live in seconds.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to set expiration on
// - seconds: expiration time in seconds
//
// Returns:
// - ok: true if the timeout was set
// - err: error message if failed, empty string on success
expire :: proc(c: ^Client, key: string, seconds: int) -> (ok: bool, err: string) {
    v, e := exec(c, "EXPIRE", key, fmt.tprintf("%d", seconds))
    if e != "" do return false, e
    return v.integer == 1, ""
}

// Sets a key's time to live in milliseconds.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to set expiration on
// - ms: expiration time in milliseconds
//
// Returns:
// - ok: true if the timeout was set
// - err: error message if failed, empty string on success
pexpire :: proc(c: ^Client, key: string, ms: int) -> (ok: bool, err: string) {
    v, e := exec(c, "PEXPIRE", key, fmt.tprintf("%d", ms))
    if e != "" do return false, e
    return v.integer == 1, ""
}

// Removes the expiration from a key.
//
// Inputs:
// - c: pointer to the Client
// - key: the key to remove expiration from
//
// Returns:
// - ok: true if the expiration was removed
// - err: error message if failed, empty string on success
persist :: proc(c: ^Client, key: string) -> (ok: bool, err: string) {
    v, e := exec(c, "PERSIST", key)
    if e != "" do return false, e
    return v.integer == 1, ""
}

// Returns the time to live of a key in seconds.
//
// Inputs:
// - c: pointer to the Client
// - key: the key
//
// Returns:
// - seconds: time to live in seconds (-2 if key doesn't exist, -1 if no expiration)
// - err: error message if failed, empty string on success
ttl :: proc(c: ^Client, key: string) -> (seconds: i64, err: string) {
    v, e := exec(c, "TTL", key)
    if e != "" do return -2, e
    return v.integer, ""
}

// Returns the time to live of a key in milliseconds.
//
// Inputs:
// - c: pointer to the Client
// - key: the key
//
// Returns:
// - ms: time to live in milliseconds (-2 if key doesn't exist, -1 if no expiration)
// - err: error message if failed, empty string on success
pttl :: proc(c: ^Client, key: string) -> (ms: i64, err: string) {
    v, e := exec(c, "PTTL", key)
    if e != "" do return -2, e
    return v.integer, ""
}

// Returns all keys matching a pattern.
//
// Inputs:
// - c: pointer to the Client
// - pattern: the pattern to match (glob-style)
//
// Returns:
// - result: array of matching keys
// - err: error message if failed, empty string on success
keys :: proc(c: ^Client, pattern: string) -> (result: []string, err: string) {
    v, e := exec(c, "KEYS", pattern)
    if e != "" do return nil, e
    result = make([]string, len(v.array))
    for elem, i in v.array {
        result[i] = strings.clone(elem.str)
    }
    return result, ""
}

// Returns the type of a key.
//
// Inputs:
// - c: pointer to the Client
// - key: the key
//
// Returns:
// - t: the type of the key (string, list, set, zset, hash, none)
// - err: error message if failed, empty string on success
key_type :: proc(c: ^Client, key: string) -> (t: string, err: string) {
    v, e := exec(c, "TYPE", key)
    if e != "" do return "", e
    return v.str, ""
}

// Renames a key to a new name.
//
// Inputs:
// - c: pointer to the Client
// - key: the current key name
// - newkey: the new key name
//
// Returns:
// - ok: true if the key was renamed
// - err: error message if failed, empty string on success
rename :: proc(c: ^Client, key, newkey: string) -> (ok: bool, err: string) {
    v, e := exec(c, "RENAME", key, newkey)
    if e != "" do return false, e
    return v.str == "OK", ""
}

// ---------------------------------------------------------------------------
// List Commands
// ---------------------------------------------------------------------------

// Prepends one or more values to a list.
//
// Inputs:
// - c: pointer to the Client
// - key: the list key
// - values: values to prepend
//
// Returns:
// - length: length of the list after the operation
// - err: error message if failed, empty string on success
lpush :: proc(c: ^Client, key: string, values: ..string) -> (length: i64, err: string) {
    args := make([]string, len(values) + 2, context.temp_allocator)
    args[0] = "LPUSH"
    args[1] = key
    copy(args[2:], values)
    v, e := exec(c, ..args)
    if e != "" do return 0, e
    return v.integer, ""
}

// Appends one or more values to a list.
//
// Inputs:
// - c: pointer to the Client
// - key: the list key
// - values: values to append
//
// Returns:
// - length: length of the list after the operation
// - err: error message if failed, empty string on success
rpush :: proc(c: ^Client, key: string, values: ..string) -> (length: i64, err: string) {
    args := make([]string, len(values) + 2, context.temp_allocator)
    args[0] = "RPUSH"
    args[1] = key
    copy(args[2:], values)
    v, e := exec(c, ..args)
    if e != "" do return 0, e
    return v.integer, ""
}

// Removes and returns the first element of a list.
//
// Inputs:
// - c: pointer to the Client
// - key: the list key
//
// Returns:
// - value: the first element of the list
// - found: true if the list exists and is not empty
// - err: error message if failed, empty string on success
lpop :: proc(c: ^Client, key: string) -> (value: string, found: bool, err: string) {
    v, e := exec(c, "LPOP", key)
    if e != "" do return "", false, e
    if v.kind == .Null do return "", false, ""
    return v.str, true, ""
}

// Removes and returns the last element of a list.
//
// Inputs:
// - c: pointer to the Client
// - key: the list key
//
// Returns:
// - value: the last element of the list
// - found: true if the list exists and is not empty
// - err: error message if failed, empty string on success
rpop :: proc(c: ^Client, key: string) -> (value: string, found: bool, err: string) {
    v, e := exec(c, "RPOP", key)
    if e != "" do return "", false, e
    if v.kind == .Null do return "", false, ""
    return v.str, true, ""
}

// Returns a range of elements from a list.
//
// Inputs:
// - c: pointer to the Client
// - key: the list key
// - start: start index (0-based)
// - stop: stop index (inclusive, -1 for end of list)
//
// Returns:
// - values: array of elements in the range
// - err: error message if failed, empty string on success
lrange :: proc(c: ^Client, key: string, start, stop: int) -> (values: []string, err: string) {
    v, e := exec(c, "LRANGE", key,
        fmt.tprintf("%d", start),
        fmt.tprintf("%d", stop))
    if e != "" do return nil, e
    values = make([]string, len(v.array))
    for elem, i in v.array {
        values[i] = strings.clone(elem.str)
    }
    return values, ""
}

// Returns the length of a list.
//
// Inputs:
// - c: pointer to the Client
// - key: the list key
//
// Returns:
// - length: length of the list
// - err: error message if failed, empty string on success
llen :: proc(c: ^Client, key: string) -> (length: i64, err: string) {
    v, e := exec(c, "LLEN", key)
    if e != "" do return 0, e
    return v.integer, ""
}

// Returns the element at a given index in a list.
//
// Inputs:
// - c: pointer to the Client
// - key: the list key
// - index: the index (0-based, negative for from end)
//
// Returns:
// - value: the element at the index
// - found: true if the index is valid
// - err: error message if failed, empty string on success
lindex :: proc(c: ^Client, key: string, index: int) -> (value: string, found: bool, err: string) {
    v, e := exec(c, "LINDEX", key, fmt.tprintf("%d", index))
    if e != "" do return "", false, e
    if v.kind == .Null do return "", false, ""
    return v.str, true, ""
}

// Sets the value of an element in a list by index.
//
// Inputs:
// - c: pointer to the Client
// - key: the list key
// - index: the index of the element
// - value: the new value
//
// Returns:
// - ok: true if the operation succeeded
// - err: error message if failed, empty string on success
lset :: proc(c: ^Client, key: string, index: int, value: string) -> (ok: bool, err: string) {
    v, e := exec(c, "LSET", key, fmt.tprintf("%d", index), value)
    if e != "" do return false, e
    return v.str == "OK", ""
}

// Removes elements from a list.
//
// Inputs:
// - c: pointer to the Client
// - key: the list key
// - count: number of elements to remove (0 = all, positive = from start, negative = from end)
// - value: the value to remove
//
// Returns:
// - removed: number of elements removed
// - err: error message if failed, empty string on success
lrem :: proc(c: ^Client, key: string, count: int, value: string) -> (removed: i64, err: string) {
    v, e := exec(c, "LREM", key, fmt.tprintf("%d", count), value)
    if e != "" do return 0, e
    return v.integer, ""
}

// Trims a list to the specified range.
//
// Inputs:
// - c: pointer to the Client
// - key: the list key
// - start: start index
// - stop: stop index
//
// Returns:
// - ok: true if the operation succeeded
// - err: error message if failed, empty string on success
ltrim :: proc(c: ^Client, key: string, start, stop: int) -> (ok: bool, err: string) {
    v, e := exec(c, "LTRIM", key,
        fmt.tprintf("%d", start),
        fmt.tprintf("%d", stop))
    if e != "" do return false, e
    return v.str == "OK", ""
}

// ---------------------------------------------------------------------------
// Hash Commands
// ---------------------------------------------------------------------------

// Sets a field-value pair in a hash.
//
// Inputs:
// - c: pointer to the Client
// - key: the hash key
// - field: the field name
// - value: the field value
//
// Returns:
// - added: 1 if new field was created, 0 if field was updated
// - err: error message if failed, empty string on success
hset :: proc(c: ^Client, key, field, value: string) -> (added: i64, err: string) {
    v, e := exec(c, "HSET", key, field, value)
    if e != "" do return 0, e
    return v.integer, ""
}

// Sets multiple field-value pairs in a hash.
//
// Inputs:
// - c: pointer to the Client
// - key: the hash key
// - pairs: alternating field-value pairs
//
// Returns:
// - ok: true if the operation succeeded
// - err: error message if failed, empty string on success
hmset :: proc(c: ^Client, key: string, pairs: ..string) -> (ok: bool, err: string) {
    args := make([]string, len(pairs) + 2, context.temp_allocator)
    args[0] = "HSET"
    args[1] = key
    copy(args[2:], pairs)
    v, e := exec(c, ..args)
    if e != "" do return false, e
    return true, ""
}

// Gets the value of a field in a hash.
//
// Inputs:
// - c: pointer to the Client
// - key: the hash key
// - field: the field name
//
// Returns:
// - value: the value of the field
// - found: true if the field exists
// - err: error message if failed, empty string on success
hget :: proc(c: ^Client, key, field: string) -> (value: string, found: bool, err: string) {
    v, e := exec(c, "HGET", key, field)
    if e != "" do return "", false, e
    if v.kind == .Null do return "", false, ""
    return v.str, true, ""
}

// Gets the values of multiple fields in a hash.
//
// Inputs:
// - c: pointer to the Client
// - key: the hash key
// - fields: the field names
//
// Returns:
// - values: array of Maybe(string) containing the field values
// - err: error message if failed, empty string on success
hmget :: proc(c: ^Client, key: string, fields: ..string) -> (values: []Maybe(string), err: string) {
    args := make([]string, len(fields) + 2, context.temp_allocator)
    args[0] = "HMGET"
    args[1] = key
    copy(args[2:], fields)
    v, e := exec(c, ..args)
    if e != "" do return nil, e
    values = make([]Maybe(string), len(v.array))
    for elem, i in v.array {
        if elem.kind == .Null {
            values[i] = nil
        } else {
            values[i] = strings.clone(elem.str)
        }
    }
    return values, ""
}

// Deletes one or more fields from a hash.
//
// Inputs:
// - c: pointer to the Client
// - key: the hash key
// - fields: the field names to delete
//
// Returns:
// - count: number of fields that were deleted
// - err: error message if failed, empty string on success
hdel :: proc(c: ^Client, key: string, fields: ..string) -> (count: i64, err: string) {
    args := make([]string, len(fields) + 2, context.temp_allocator)
    args[0] = "HDEL"
    args[1] = key
    copy(args[2:], fields)
    v, e := exec(c, ..args)
    if e != "" do return 0, e
    return v.integer, ""
}

// Checks if a field exists in a hash.
//
// Inputs:
// - c: pointer to the Client
// - key: the hash key
// - field: the field name
//
// Returns:
// - exists: true if the field exists
// - err: error message if failed, empty string on success
hexists :: proc(c: ^Client, key, field: string) -> (exists: bool, err: string) {
    v, e := exec(c, "HEXISTS", key, field)
    if e != "" do return false, e
    return v.integer == 1, ""
}

// Returns all fields and values in a hash.
//
// Inputs:
// - c: pointer to the Client
// - key: the hash key
//
// Returns:
// - result: map of field names to values
// - err: error message if failed, empty string on success
hgetall :: proc(c: ^Client, key: string) -> (result: map[string]string, err: string) {
    v, e := exec(c, "HGETALL", key)
    if e != "" do return nil, e
    result = make(map[string]string)
    i := 0
    for i + 1 < len(v.array) {
        k  := strings.clone(v.array[i].str)
        val := strings.clone(v.array[i+1].str)
        result[k] = val
        i += 2
    }
    return result, ""
}

// Returns all field names in a hash.
//
// Inputs:
// - c: pointer to the Client
// - key: the hash key
//
// Returns:
// - fields: array of field names
// - err: error message if failed, empty string on success
hkeys :: proc(c: ^Client, key: string) -> (fields: []string, err: string) {
    v, e := exec(c, "HKEYS", key)
    if e != "" do return nil, e
    fields = make([]string, len(v.array))
    for elem, i in v.array {
        fields[i] = strings.clone(elem.str)
    }
    return fields, ""
}

// Returns all values in a hash.
//
// Inputs:
// - c: pointer to the Client
// - key: the hash key
//
// Returns:
// - values: array of values
// - err: error message if failed, empty string on success
hvals :: proc(c: ^Client, key: string) -> (values: []string, err: string) {
    v, e := exec(c, "HVALS", key)
    if e != "" do return nil, e
    values = make([]string, len(v.array))
    for elem, i in v.array {
        values[i] = strings.clone(elem.str)
    }
    return values, ""
}

// Returns the number of fields in a hash.
//
// Inputs:
// - c: pointer to the Client
// - key: the hash key
//
// Returns:
// - length: number of fields in the hash
// - err: error message if failed, empty string on success
hlen :: proc(c: ^Client, key: string) -> (length: i64, err: string) {
    v, e := exec(c, "HLEN", key)
    if e != "" do return 0, e
    return v.integer, ""
}

// Increments the value of a field in a hash by a delta.
//
// Inputs:
// - c: pointer to the Client
// - key: the hash key
// - field: the field name
// - delta: the amount to increment by
//
// Returns:
// - n: the new value after incrementing
// - err: error message if failed, empty string on success
hincrby :: proc(c: ^Client, key, field: string, delta: i64) -> (n: i64, err: string) {
    v, e := exec(c, "HINCRBY", key, field, fmt.tprintf("%d", delta))
    if e != "" do return 0, e
    return v.integer, ""
}

// ---------------------------------------------------------------------------
// Set Commands
// ---------------------------------------------------------------------------

// Adds one or more members to a set.
//
// Inputs:
// - c: pointer to the Client
// - key: the set key
// - members: members to add
//
// Returns:
// - added: number of members that were added
// - err: error message if failed, empty string on success
sadd :: proc(c: ^Client, key: string, members: ..string) -> (added: i64, err: string) {
    args := make([]string, len(members) + 2, context.temp_allocator)
    args[0] = "SADD"
    args[1] = key
    copy(args[2:], members)
    v, e := exec(c, ..args)
    if e != "" do return 0, e
    return v.integer, ""
}

// Removes one or more members from a set.
//
// Inputs:
// - c: pointer to the Client
// - key: the set key
// - members: members to remove
//
// Returns:
// - removed: number of members that were removed
// - err: error message if failed, empty string on success
srem :: proc(c: ^Client, key: string, members: ..string) -> (removed: i64, err: string) {
    args := make([]string, len(members) + 2, context.temp_allocator)
    args[0] = "SREM"
    args[1] = key
    copy(args[2:], members)
    v, e := exec(c, ..args)
    if e != "" do return 0, e
    return v.integer, ""
}

// Returns all members of a set.
//
// Inputs:
// - c: pointer to the Client
// - key: the set key
//
// Returns:
// - members: array of members
// - err: error message if failed, empty string on success
smembers :: proc(c: ^Client, key: string) -> (members: []string, err: string) {
    v, e := exec(c, "SMEMBERS", key)
    if e != "" do return nil, e
    members = make([]string, len(v.array))
    for elem, i in v.array {
        members[i] = strings.clone(elem.str)
    }
    return members, ""
}

// Checks if a member is in a set.
//
// Inputs:
// - c: pointer to the Client
// - key: the set key
// - member: the member to check
//
// Returns:
// - is_member: true if the member exists in the set
// - err: error message if failed, empty string on success
sismember :: proc(c: ^Client, key, member: string) -> (is_member: bool, err: string) {
    v, e := exec(c, "SISMEMBER", key, member)
    if e != "" do return false, e
    return v.integer == 1, ""
}

// Returns the number of members in a set.
//
// Inputs:
// - c: pointer to the Client
// - key: the set key
//
// Returns:
// - count: number of members in the set
// - err: error message if failed, empty string on success
scard :: proc(c: ^Client, key: string) -> (count: i64, err: string) {
    v, e := exec(c, "SCARD", key)
    if e != "" do return 0, e
    return v.integer, ""
}

// Returns the union of multiple sets.
//
// Inputs:
// - c: pointer to the Client
// - keys: the set keys
//
// Returns:
// - members: array of members in the union
// - err: error message if failed, empty string on success
sunion :: proc(c: ^Client, keys: ..string) -> (members: []string, err: string) {
    args := make([]string, len(keys) + 1, context.temp_allocator)
    args[0] = "SUNION"
    copy(args[1:], keys)
    v, e := exec(c, ..args)
    if e != "" do return nil, e
    members = make([]string, len(v.array))
    for elem, i in v.array {
        members[i] = strings.clone(elem.str)
    }
    return members, ""
}

// Returns the intersection of multiple sets.
//
// Inputs:
// - c: pointer to the Client
// - keys: the set keys
//
// Returns:
// - members: array of members in the intersection
// - err: error message if failed, empty string on success
sinter :: proc(c: ^Client, keys: ..string) -> (members: []string, err: string) {
    args := make([]string, len(keys) + 1, context.temp_allocator)
    args[0] = "SINTER"
    copy(args[1:], keys)
    v, e := exec(c, ..args)
    if e != "" do return nil, e
    members = make([]string, len(v.array))
    for elem, i in v.array {
        members[i] = strings.clone(elem.str)
    }
    return members, ""
}

// Returns the difference of multiple sets.
//
// Inputs:
// - c: pointer to the Client
// - keys: the set keys
//
// Returns:
// - members: array of members in the difference
// - err: error message if failed, empty string on success
sdiff :: proc(c: ^Client, keys: ..string) -> (members: []string, err: string) {
    args := make([]string, len(keys) + 1, context.temp_allocator)
    args[0] = "SDIFF"
    copy(args[1:], keys)
    v, e := exec(c, ..args)
    if e != "" do return nil, e
    members = make([]string, len(v.array))
    for elem, i in v.array {
        members[i] = strings.clone(elem.str)
    }
    return members, ""
}

// ---------------------------------------------------------------------------
// Sorted Set (ZSET)
// ---------------------------------------------------------------------------

// Adds one or more members to a sorted set.
//
// Inputs:
// - c: pointer to the Client
// - key: the sorted set key
// - score: the score of the member
// - member: the member to add
//
// Returns:
// - added: number of members that were added
// - err: error message if failed, empty string on success
zadd :: proc(c: ^Client, key: string, score: f64, member: string) -> (added: i64, err: string) {
    v, e := exec(c, "ZADD", key, fmt.tprintf("%f", score), member)
    if e != "" do return 0, e
    return v.integer, ""
}

// Returns a range of members in a sorted set.
//
// Inputs:
// - c: pointer to the Client
// - key: the sorted set key
// - start: start index (0-based)
// - stop: stop index (inclusive, -1 for end)
// - with_scores: whether to include scores in the output
//
// Returns:
// - members: array of members (or member-score pairs if with_scores is true)
// - err: error message if failed, empty string on success
zrange :: proc(c: ^Client, key: string, start, stop: int, with_scores := false) -> (members: []string, err: string) {
    if with_scores {
        v, e := exec(c, "ZRANGE", key, fmt.tprintf("%d", start), fmt.tprintf("%d", stop), "WITHSCORES")
        if e != "" do return nil, e
        members = make([]string, len(v.array))
        for elem, i in v.array {
            members[i] = strings.clone(elem.str)
        }
        return members, ""
    } else {
        v, e := exec(c, "ZRANGE", key, fmt.tprintf("%d", start), fmt.tprintf("%d", stop))
        if e != "" do return nil, e
        members = make([]string, len(v.array))
        for elem, i in v.array {
            members[i] = strings.clone(elem.str)
        }
        return members, ""
    }
}

// Returns the rank of a member in a sorted set.
//
// Inputs:
// - c: pointer to the Client
// - key: the sorted set key
// - member: the member
//
// Returns:
// - rank: the rank (0-based)
// - found: true if the member exists
// - err: error message if failed, empty string on success
zrank :: proc(c: ^Client, key, member: string) -> (rank: i64, found: bool, err: string) {
    v, e := exec(c, "ZRANK", key, member)
    if e != "" do return 0, false, e
    if v.kind == .Null do return 0, false, ""
    return v.integer, true, ""
}

// Returns the score of a member in a sorted set.
//
// Inputs:
// - c: pointer to the Client
// - key: the sorted set key
// - member: the member
//
// Returns:
// - score: the score as a string
// - found: true if the member exists
// - err: error message if failed, empty string on success
zscore :: proc(c: ^Client, key, member: string) -> (score: string, found: bool, err: string) {
    v, e := exec(c, "ZSCORE", key, member)
    if e != "" do return "", false, e
    if v.kind == .Null do return "", false, ""
    return v.str, true, ""
}

// Removes one or more members from a sorted set.
//
// Inputs:
// - c: pointer to the Client
// - key: the sorted set key
// - members: members to remove
//
// Returns:
// - removed: number of members that were removed
// - err: error message if failed, empty string on success
zrem :: proc(c: ^Client, key: string, members: ..string) -> (removed: i64, err: string) {
    args := make([]string, len(members) + 2, context.temp_allocator)
    args[0] = "ZREM"
    args[1] = key
    copy(args[2:], members)
    v, e := exec(c, ..args)
    if e != "" do return 0, e
    return v.integer, ""
}

// Returns the number of members in a sorted set.
//
// Inputs:
// - c: pointer to the Client
// - key: the sorted set key
//
// Returns:
// - count: number of members in the sorted set
// - err: error message if failed, empty string on success
zcard :: proc(c: ^Client, key: string) -> (count: i64, err: string) {
    v, e := exec(c, "ZCARD", key)
    if e != "" do return 0, e
    return v.integer, ""
}

// ---------------------------------------------------------------------------
// Server Commands
// ---------------------------------------------------------------------------

// Authenticates the connection with a password.
//
// Inputs:
// - c: pointer to the Client
// - password: the password
//
// Returns:
// - ok: true if authentication succeeded
// - err: error message if failed, empty string on success
auth :: proc(c: ^Client, password: string) -> (ok: bool, err: string) {
    v, e := exec(c, "AUTH", password)
    if e != "" do return false, e
    return v.str == "OK", ""
}

// Selects a Redis database.
//
// Inputs:
// - c: pointer to the Client
// - db: the database number (0-15)
//
// Returns:
// - ok: true if the operation succeeded
// - err: error message if failed, empty string on success
select_db :: proc(c: ^Client, db: int) -> (ok: bool, err: string) {
    v, e := exec(c, "SELECT", fmt.tprintf("%d", db))
    if e != "" do return false, e
    return v.str == "OK", ""
}

// Deletes all keys in the current database.
//
// Inputs:
// - c: pointer to the Client
//
// Returns:
// - ok: true if the operation succeeded
// - err: error message if failed, empty string on success
flushdb :: proc(c: ^Client) -> (ok: bool, err: string) {
    v, e := exec(c, "FLUSHDB")
    if e != "" do return false, e
    return v.str == "OK", ""
}

// Deletes all keys in all databases.
//
// Inputs:
// - c: pointer to the Client
//
// Returns:
// - ok: true if the operation succeeded
// - err: error message if failed, empty string on success
flushall :: proc(c: ^Client) -> (ok: bool, err: string) {
    v, e := exec(c, "FLUSHALL")
    if e != "" do return false, e
    return v.str == "OK", ""
}

// Returns the number of keys in the current database.
//
// Inputs:
// - c: pointer to the Client
//
// Returns:
// - size: number of keys in the current database
// - err: error message if failed, empty string on success
dbsize :: proc(c: ^Client) -> (size: i64, err: string) {
    v, e := exec(c, "DBSIZE")
    if e != "" do return 0, e
    return v.integer, ""
}

// ---------------------------------------------------------------------------
// Pipelining
// ---------------------------------------------------------------------------

Pipeline :: struct {
    client:   ^Client,
    commands: [dynamic]string,
}

// Begins a new pipeline.
//
// Inputs:
// - c: pointer to the Client
//
// Returns:
// - Pipeline: the pipeline struct for queuing commands
pipeline_begin :: proc(c: ^Client) -> Pipeline {
    return Pipeline{
        client   = c,
        commands = make([dynamic]string),
    }
}

// Queues a command in the pipeline.
//
// Inputs:
// - p: pointer to the Pipeline
// - args: command arguments
pipeline_queue :: proc(p: ^Pipeline, args: ..string) {
    cmd := build_command(args)
    append(&p.commands, cmd)
}

// Executes all queued commands in the pipeline.
//
// Inputs:
// - p: pointer to the Pipeline
//
// Returns:
// - results: array of Values returned by the commands
// - err: error message if failed, empty string on success
pipeline_exec :: proc(p: ^Pipeline) -> (results: []Value, err: string) {
    // Send all commands in a single write
    sb := strings.builder_make(context.temp_allocator)
    for cmd in p.commands {
        strings.write_string(&sb, cmd)
    }
    if !send(p.client, strings.to_string(sb)) {
        return nil, "pipeline send error"
    }
    // Read all responses
    results = make([]Value, len(p.commands))
    for i in 0..<len(p.commands) {
        v, ok := read_value(p.client)
        if !ok {
            delete(results)
            return nil, fmt.tprintf("pipeline response read error [%d]", i)
        }
        results[i] = v
    }
    delete(p.commands)
    return results, ""
}

// ---------------------------------------------------------------------------
// Value Utilities
// ---------------------------------------------------------------------------

// Frees memory allocated for a Value.
//
// Inputs:
// - v: pointer to the Value to destroy
value_destroy :: proc(v: ^Value) {
    switch v.kind {
    case .Simple_String, .Error, .Bulk_String:
        delete(v.str)
    case .Array:
        for &elem in v.array {
            value_destroy(&elem)
        }
        delete(v.array)
    case .Integer, .Null:
        // nothing to free
    }
}

// Prints a Value for debugging purposes.
//
// Inputs:
// - v: the Value to print
// - indent: indentation level for nested values
value_print :: proc(v: Value, indent := 0) {
    prefix := strings.repeat(" ", indent * 2, context.temp_allocator)
    switch v.kind {
    case .Simple_String:
        fmt.printf("%s(str) %q\n", prefix, v.str)
    case .Bulk_String:
        fmt.printf("%s(bulk) %q\n", prefix, v.str)
    case .Error:
        fmt.printf("%s(err) %s\n", prefix, v.str)
    case .Integer:
        fmt.printf("%s(int) %d\n", prefix, v.integer)
    case .Null:
        fmt.printf("%s(null)\n", prefix)
    case .Array:
        fmt.printf("%s(array)[%d]\n", prefix, len(v.array))
        for elem in v.array {
            value_print(elem, indent + 1)
        }
    }
}
