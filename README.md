# lru-cache

Zero-dependency, thread-safe O(1) LRU cache implementations for Crystal (`>= 1.22.0`), built on a custom `Atomic(UInt32)` TTAS spin-then-yield lock (`FastLock`) and lock-free `Atomic(Int64)` counters for full compatibility with both single-thread fibers and `-Dexecution_context` multi-threading.

## Implementations

- **`LruCache::Cache(K, V)`** — Entry-count-bounded O(1) LRU cache backed by a contiguous array-indexed intrusive doubly-linked list and intrusive chained hash table (zero per-node heap allocations). Distinguishes cache misses from cached `nil` values via `#fetch_if_present`, supports `#fetch` outside the lock, `#delete_if`, `capacity == 0` disabled mode, and lock-free `on_evict` callbacks.
- **`LruCache::ByteCache(K, V)`** — Byte-budget-bounded (weighted) O(1) LRU cache with automatic `Bytes#size`/`String#bytesize` inference, optional custom `weight_fn`, explicit per-put `cost`, oversized entry rejection, prefix/predicate invalidation (`#delete_if`), and `on_evict` callbacks.
- **`LruCache::ShardedByteCache(K, V)`** — Power-of-2 sharded `ByteCache` partitioning keys across independent, cache-line-padded `Atomic(UInt32)` TTAS-locked shards to eliminate lock contention under multi-threaded `-Dexecution_context` workloads.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  lru-cache:
    github: algo-cr/lru-cache
    version: ~> 1.0.0
```

Requires Crystal `>= 1.22.0` and has zero third-party dependencies.

## Usage

```crystal
require "lru-cache"

# 1. Entry-bounded LRU cache (supports negative caching via fetch_if_present)
cache = LruCache::Cache(String, String?).new(1024, on_evict: ->(k : String, v : String?) {
  # Invoked outside the internal lock on eviction, overwrite, delete, delete_if, or clear
  nil
})
cache.put("present", "value")
cache.put("absent", nil)
cache.fetch_if_present("absent") # => {true, nil}
cache.fetch("lazy") { |k| "computed:#{k}" }

# 2. Byte-budget-bounded LRU cache (e.g. SSTable block cache)
blocks = LruCache::ByteCache(Tuple(UInt64, UInt64), Bytes).new(32 * 1024 * 1024)
blocks.put({1_u64, 0_u64}, Bytes.new(4096))
blocks.delete_if { |k, _| k[0] == 1_u64 } # invalidate all blocks for table 1

# 3. Sharded byte cache for multi-threaded workloads
sharded = LruCache::ShardedByteCache(String, Bytes).new(64 * 1024 * 1024, shards: 16)
sharded.put("chunk:1", Bytes.new(8192))
sharded.get("chunk:1")
```

## Development

```bash
crystal tool format --check src spec bench
crystal spec
crystal spec -Dexecution_context
crystal build --release -Dexecution_context bench/benchmark.cr -o bin/benchmark
./bin/benchmark
./bin/benchmark --json
```

## License

MIT — see [LICENSE](LICENSE).
