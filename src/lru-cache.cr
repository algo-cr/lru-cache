require "./lru_cache/cache"
require "./lru_cache/byte_cache"
require "./lru_cache/sharded_cache"

# Zero-dependency, thread-safe O(1) LRU cache implementations for Crystal:
#
# - `LruCache::Cache(K, V)` — entry-count-bounded LRU cache.
# - `LruCache::ByteCache(K, V)` — byte-budget-bounded (weighted) LRU cache.
# - `LruCache::ShardedByteCache(K, V)` — power-of-2 sharded `ByteCache` for low
#   lock contention under multi-threaded `-Dexecution_context` workloads.
module LruCache
  VERSION = "0.1.0"
end
