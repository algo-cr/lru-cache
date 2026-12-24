require "./byte_cache"

module LruCache
  # Power-of-2 sharded wrapper over `ByteCache(K, V)` that partitions keys
  # across independent, cache-line-padded shards protected by custom
  # `Atomic(UInt32)` TTAS spin-then-yield locks (`FastLock`) to reduce lock
  # contention under multi-threaded `-Dexecution_context` workloads.
  #
  # The total `capacity_bytes` budget is divided evenly across all shards
  # (with any remainder distributed 1 byte per shard to the first `rem` shards
  # so the sum of shard capacities equals `capacity_bytes` exactly).
  #
  # ```
  # cache = LruCache::ShardedByteCache(String, Bytes).new(64 * 1024 * 1024, shards: 16)
  # cache.put("chunk:1", Bytes.new(8192))
  # cache.get("chunk:1")
  # ```
  class ShardedByteCache(K, V)
    # Default number of independent cache shards.
    DEFAULT_SHARDS = 16

    # Total byte capacity across all shards (`0` disables caching).
    getter capacity_bytes : Int64

    # Number of shards (always a positive power of 2).
    getter shard_count : Int32

    @shards : Array(ByteCache(K, V))
    @shard_mask : UInt64

    # Creates a sharded byte cache with total budget *capacity_bytes* split
    # across *shards* independent `ByteCache` instances.
    #
    # Raises `ArgumentError` if *capacity_bytes* is negative or if *shards* is
    # not a positive power of 2.
    def initialize(
      capacity_bytes : Int,
      shards : Int32 = DEFAULT_SHARDS,
      weight_fn : Proc(V, Int64)? = nil,
      on_evict : Proc(K, V, Nil)? = nil,
    )
      cap = capacity_bytes.to_i64
      raise ArgumentError.new("capacity_bytes must be non-negative, got #{cap}") if cap < 0_i64
      if shards <= 0 || (shards & (shards - 1)) != 0
        raise ArgumentError.new("shards must be a positive power of 2, got #{shards}")
      end

      @capacity_bytes = cap
      @shard_count = shards
      @shard_mask = (shards - 1).to_u64

      base = cap // shards.to_i64
      rem = cap % shards.to_i64
      @shards = Array(ByteCache(K, V)).new(shards) do |i|
        shard_cap = base + (i.to_i64 < rem ? 1_i64 : 0_i64)
        ByteCache(K, V).new(shard_cap, weight_fn: weight_fn, on_evict: on_evict)
      end
    end

    # Returns `true` when `capacity_bytes > 0`.
    def enabled? : Bool
      @capacity_bytes > 0_i64
    end

    # Sum of `used_bytes` across all shards.
    def used_bytes : Int64
      total = 0_i64
      @shards.each { |s| total += s.used_bytes }
      total
    end

    # Sum of entry counts across all shards.
    def size : Int32
      total = 0
      @shards.each { |s| total += s.size }
      total
    end

    # Returns `true` if every shard is empty.
    def empty? : Bool
      @shards.all?(&.empty?)
    end

    # Cumulative cache hit count across all shards.
    def hits : Int64
      total = 0_i64
      @shards.each { |s| total += s.hits }
      total
    end

    # Cumulative cache miss count across all shards.
    def misses : Int64
      total = 0_i64
      @shards.each { |s| total += s.misses }
      total
    end

    # Cumulative eviction count across all shards.
    def evictions : Int64
      total = 0_i64
      @shards.each { |s| total += s.evictions }
      total
    end

    # Aggregate hit rate across all shards (`0.0` when no lookups have occurred).
    def hit_rate : Float64
      h = hits
      m = misses
      total = h + m
      total == 0_i64 ? 0.0 : h.to_f / total.to_f
    end

    # Resets `hits`, `misses`, and `evictions` counters on all shards.
    def reset_stats : Nil
      @shards.each(&.reset_stats)
    end

    # Looks up `key` in its assigned shard, returning `{true, value}` on hit or
    # `{false, nil}` on miss.
    def fetch_if_present(key : K) : {Bool, V?}
      return {false, nil} if @capacity_bytes == 0_i64
      h = LruCache.fast_hash(key)
      shard_for_hash(h).fetch_if_present_with_hash(key, h)
    end

    # Looks up `key` in its assigned shard, promoting it to MRU on hit.
    def get(key : K) : V?
      return nil if @capacity_bytes == 0_i64
      h = LruCache.fast_hash(key)
      shard_for_hash(h).get_with_hash(key, h)
    end

    # Alias for `#get`.
    def get?(key : K) : V?
      get(key)
    end

    # Returns cached value for `key` if present; otherwise yields `key` outside
    # the shard lock, caches the computed value, and returns it.
    def fetch(key : K, cost : Int? = nil, & : K -> V) : V
      return yield key if @capacity_bytes == 0_i64
      h = LruCache.fast_hash(key)
      shard_for_hash(h).fetch_with_hash(key, cost, h) { |k| yield k }
    end

    # Peeks `key` without modifying LRU order or stats.
    def peek(key : K) : V?
      return nil if @capacity_bytes == 0_i64
      h = LruCache.fast_hash(key)
      shard_for_hash(h).peek_with_hash(key, h)
    end

    # Returns `true` if `key` is present, without modifying LRU order or stats.
    def has_key?(key : K) : Bool
      return false if @capacity_bytes == 0_i64
      h = LruCache.fast_hash(key)
      shard_for_hash(h).has_key_with_hash?(key, h)
    end

    # Alias for `#has_key?`.
    def includes?(key : K) : Bool
      has_key?(key)
    end

    # Inserts or updates `key => value` in its assigned shard. Returns `true` if
    # admitted, or `false` if disabled or `cost` exceeds that shard's budget.
    def put(key : K, value : V, cost : Int? = nil) : Bool
      return false if @capacity_bytes == 0_i64
      h = LruCache.fast_hash(key)
      shard_for_hash(h).put_with_hash(key, value, cost, h)
    end

    # Deletes `key` from its assigned shard if present, returning the removed
    # value or `nil`.
    def delete(key : K) : V?
      return nil if @capacity_bytes == 0_i64
      h = LruCache.fast_hash(key)
      shard_for_hash(h).delete_with_hash(key, h)
    end

    # Removes all entries matching the predicate across every shard and returns
    # the total number of entries removed.
    def delete_if(& : K, V -> Bool) : Int32
      return 0 if @capacity_bytes == 0_i64
      total = 0
      @shards.each do |shard|
        total += shard.delete_if { |k, v| yield k, v }
      end
      total
    end

    # Clears all shards.
    def clear : Nil
      @shards.each(&.clear)
    end

    @[AlwaysInline]
    private def shard_for_hash(h : UInt64) : ByteCache(K, V)
      # Use high bits of the 64-bit hash so shard selection is completely
      # decorrelated from each shard's low-bit bucket table mask.
      @shards.unsafe_fetch(((h >> 40) & @shard_mask).to_i32)
    end
  end
end
