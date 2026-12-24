require "./lru_cache/cache"
require "./lru_cache/byte_cache"
require "./lru_cache/sharded_cache"

# Zero-dependency, thread-safe O(1) LRU cache implementations for Crystal:
#
# - `LruCache::Cache(K, V)` — entry-count-bounded LRU cache.
# - `LruCache::ByteCache(K, V)` — byte-budget-bounded (weighted) LRU cache.
# - `LruCache::ShardedByteCache(K, V)` — power-of-2 sharded `ByteCache` for low
#   lock contention under multi-threaded `-Dexecution_context` workloads.
#
# ```
# require "lru-cache"
#
# cache = LruCache::Cache(String, Int32).new(128)
# cache.put("a", 1)
# cache.get("a") # => 1
# ```
module LruCache
  # Current shard version.
  VERSION = "0.1.0"
end
