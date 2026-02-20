 package main

import "core:fmt"
import "core:strings"

import redis "../"  // adapt the path to your project

main :: proc() {
    // -----------------------------------------------------------------------
    // 1. Connection
    // -----------------------------------------------------------------------
    c, err := redis.connect("127.0.0.1", 6379)
    if err != "" {
        fmt.eprintln("Connection failed:", err)
        return
    }
    defer redis.close(&c)
    fmt.println("Connected to Redis")

    // -----------------------------------------------------------------------
    // 2. PING
    // -----------------------------------------------------------------------
    pong, e := redis.ping(&c)
    fmt.println("PING ", pong, e)

    // -----------------------------------------------------------------------
    // 3. SET / GET
    // -----------------------------------------------------------------------
    redis.set(&c, "name", "Odin")
    val, found, _ := redis.get(&c, "name")
    fmt.println("GET name ", val, found)

    // SET with expiration (EX)
    redis.set_ex(&c, "session", "abc123", 60) // expires in 60s
    t, _ := redis.ttl(&c, "session")
    fmt.println("TTL session ", t, "seconds")

    // SET only if not exists (NX)
    ok, _ := redis.set_nx(&c, "name", "Other") // does not overwrite
    fmt.println("SET NX name ", ok) // false

    // -----------------------------------------------------------------------
    // 4. Counters
    // -----------------------------------------------------------------------
    redis.del(&c, "counter")
    n, _ := redis.incr(&c, "counter")
    fmt.println("INCR counter ", n)
    n, _  = redis.incrby(&c, "counter", 10)
    fmt.println("INCRBY 10 ", n)
    n, _  = redis.decr(&c, "counter")
    fmt.println("DECR ", n)

    // -----------------------------------------------------------------------
    // 5. Lists
    // -----------------------------------------------------------------------
    redis.del(&c, "list")
    redis.rpush(&c, "list", "a", "b", "c")
    redis.lpush(&c, "list", "z")

    items, _ := redis.lrange(&c, "list", 0, -1)
    fmt.println("LRANGE list 0 -1 ", items)

    length, _ := redis.llen(&c, "list")
    fmt.println("LLEN list ", length)

    popped, _, _ := redis.rpop(&c, "list")
    fmt.println("RPOP ", popped)

    // -----------------------------------------------------------------------
    // 6. Hash
    // -----------------------------------------------------------------------
    redis.del(&c, "user:1")
    redis.hmset(&c, "user:1",
        "name",  "Mario",
        "email", "mario@example.com",
        "age",   "42",
    )

    name, _, _ := redis.hget(&c, "user:1", "name")
    fmt.println("HGET user:1 name ", name)

    all, _ := redis.hgetall(&c, "user:1")
    fmt.println("HGETALL user:1 ", all)

    fields, _ := redis.hkeys(&c, "user:1")
    fmt.println("HKEYS ", fields)

    redis.hincrby(&c, "user:1", "age", 1)
    age, _, _ := redis.hget(&c, "user:1", "age")
    fmt.println("age after HINCRBY ", age)

    // -----------------------------------------------------------------------
    // 7. Set
    // -----------------------------------------------------------------------
    redis.del(&c, "tag")
    redis.sadd(&c, "tag", "odin", "redis", "programming")
    member, _ := redis.sismember(&c, "tag", "odin")
    fmt.println("SISMEMBER tag odin ", member)

    all_tags, _ := redis.smembers(&c, "tag")
    fmt.println("SMEMBERS tag ", all_tags)

    // -----------------------------------------------------------------------
    // 8. Sorted Set
    // -----------------------------------------------------------------------
    redis.del(&c, "scores")
    redis.zadd(&c, "scores", 100.0, "alice")
    redis.zadd(&c, "scores", 85.5,  "bob")
    redis.zadd(&c, "scores", 92.0,  "charlie")

    ranking, _ := redis.zrange(&c, "scores", 0, -1, true)
    fmt.println("ZRANGE scores (with score) ", ranking)

    rank, _, _ := redis.zrank(&c, "scores", "alice")
    fmt.println("ZRANK alice ", rank)

    // -----------------------------------------------------------------------
    // 9. MGET / MSET
    // -----------------------------------------------------------------------
    redis.mset(&c, "k1", "one", "k2", "two", "k3", "three")
    values, _ := redis.mget(&c, "k1", "k2", "k3", "k_missing")
    for v, i in values {
        if val, ok := v.?; ok {
            fmt.printf("  mget[%d] = %q\n", i, val)
        } else {
            fmt.printf("  mget[%d] = (nil)\n", i)
        }
    }

    // -----------------------------------------------------------------------
    // 10. Pipelining — send multiple commands without waiting for each response
    // -----------------------------------------------------------------------
    fmt.println("\n--- Pipeline ---")
    pipe := redis.pipeline_begin(&c)
    redis.pipeline_queue(&pipe, "SET", "p1", "pipeline_one")
    redis.pipeline_queue(&pipe, "SET", "p2", "pipeline_two")
    redis.pipeline_queue(&pipe, "GET", "p1")
    redis.pipeline_queue(&pipe, "GET", "p2")
    results, perr := redis.pipeline_exec(&pipe)
    if perr != "" {
        fmt.println("Pipeline error:", perr)
    } else {
        for r in results {
            redis.value_print(r)
        }
    }

    // -----------------------------------------------------------------------
    // 11. Raw command
    // -----------------------------------------------------------------------
    raw, _ := redis.exec(&c, "INFO", "server")
    // Print only the first lines of the output
    lines := strings.split(raw.str[:min(200, len(raw.str))], "\n", context.temp_allocator)
    fmt.println("\nINFO server (first lines):")
    for line in lines do fmt.println(" ", line)

    // -----------------------------------------------------------------------
    // 12. Cleanup
    // -----------------------------------------------------------------------
    redis.del(&c, "name", "session", "counter", "list",
                  "user:1", "tag", "scores",
                  "k1", "k2", "k3", "p1", "p2")
    fmt.println("\nTest keys deleted")
}
