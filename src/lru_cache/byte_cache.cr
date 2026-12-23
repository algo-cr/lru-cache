require "sync"

module LruCache
  # Thread-safe, O(1) byte-budget-bounded (weighted) LRU cache backed by an
  # intrusive doubly-linked list and a `Hash`.
  #
  # Each entry carries an `Int64` byte cost, determined in order of precedence
  # by:
  # 1. Explicit `cost` argument passed to `#put` or `#fetch`.
  # 2. Custom `weight_fn : Proc(V, Int64)?` configured at initialization.
  # 3. Default `value.bytesize.to_i64` (covers `Bytes`, `String`, `Slice(T)`)
  #    or `value.size.to_i64`.
  #
  # Entries whose cost exceeds `capacity_bytes` are not admitted (and remove any
  # stale entry previously stored under the same key). Setting `capacity_bytes`
  # to `0` puts the cache in disabled (no-op) mode.
  #
  # All operations are protected by `Sync::Mutex`. When `on_evict` is provided,
  # it is always invoked *outside* the internal lock whenever an entry leaves
  # the cache: on capacity eviction, overwrite (with the displaced value),
  # `delete`, `delete_if`, or `clear`.
  class ByteCache(K, V)
    private class Node(K, V)
      property key : K
      property value : V
      property cost : Int64
      property prev : Node(K, V)? = nil
      property next : Node(K, V)? = nil

      def initialize(@key : K, @value : V, @cost : Int64)
      end
    end

    # Maximum total byte cost retained by this cache (`0` disables caching).
    getter capacity_bytes : Int64

    @mutex = Sync::Mutex.new
    @entries : Hash(K, Node(K, V))
    @head : Node(K, V)? = nil # LRU (oldest)
    @tail : Node(K, V)? = nil # MRU (most recent)
    @used_bytes = Atomic(Int64).new(0_i64)
    @hits = Atomic(Int64).new(0_i64)
    @misses = Atomic(Int64).new(0_i64)
    @evictions = Atomic(Int64).new(0_i64)
    @weight_fn : Proc(V, Int64)?
    @on_evict : Proc(K, V, Nil)?

    def initialize(
      capacity_bytes : Int,
      @weight_fn : Proc(V, Int64)? = nil,
      @on_evict : Proc(K, V, Nil)? = nil,
    )
      cap = capacity_bytes.to_i64
      raise ArgumentError.new("capacity_bytes must be non-negative, got #{cap}") if cap < 0_i64
      @capacity_bytes = cap
      @entries = Hash(K, Node(K, V)).new
    end

    # Returns `true` when `capacity_bytes > 0`.
    def enabled? : Bool
      @capacity_bytes > 0_i64
    end

    # Current total byte cost of all cached entries.
    def used_bytes : Int64
      @used_bytes.get(:acquire)
    end

    # Current number of cached entries.
    def size : Int32
      @mutex.synchronize { @entries.size }
    end

    # Returns `true` if the cache holds no entries.
    def empty? : Bool
      @mutex.synchronize { @entries.empty? }
    end

    # Cumulative cache hit count.
    def hits : Int64
      @hits.get(:relaxed)
    end

    # Cumulative cache miss count.
    def misses : Int64
      @misses.get(:relaxed)
    end

    # Cumulative capacity-driven eviction count.
    def evictions : Int64
      @evictions.get(:relaxed)
    end

    # Fraction of lookups that hit (`0.0` when no lookups have occurred).
    def hit_rate : Float64
      h = @hits.get(:relaxed)
      m = @misses.get(:relaxed)
      total = h + m
      total == 0_i64 ? 0.0 : h.to_f / total.to_f
    end

    # Resets `hits`, `misses`, and `evictions` counters to `0`.
    def reset_stats : Nil
      @mutex.synchronize do
        @hits.set(0_i64, :relaxed)
        @misses.set(0_i64, :relaxed)
        @evictions.set(0_i64, :relaxed)
      end
    end

    # Looks up `key`, returning `{true, value}` on hit (promoting `key` to MRU)
    # or `{false, nil}` on miss.
    def fetch_if_present(key : K) : {Bool, V?}
      return {false, nil} if @capacity_bytes == 0_i64
      @mutex.synchronize do
        if node = @entries[key]?
          touch_locked(node)
          @hits.set(@hits.get(:relaxed) + 1_i64, :relaxed)
          return {true, node.value}
        end
        @misses.set(@misses.get(:relaxed) + 1_i64, :relaxed)
      end
      {false, nil}
    end

    # Looks up `key`, promoting it to MRU on hit, or returns `nil` on miss.
    def get(key : K) : V?
      return nil if @capacity_bytes == 0_i64
      @mutex.synchronize do
        if node = @entries[key]?
          touch_locked(node)
          @hits.set(@hits.get(:relaxed) + 1_i64, :relaxed)
          return node.value
        end
        @misses.set(@misses.get(:relaxed) + 1_i64, :relaxed)
      end
      nil
    end

    # Alias for `#get`.
    def get?(key : K) : V?
      get(key)
    end

    # Returns the cached value for `key` if present (promoting it to MRU);
    # otherwise yields `key` outside the internal lock, caches the computed
    # value (if it fits within `capacity_bytes`), and returns it.
    def fetch(key : K, cost : Int? = nil, & : K -> V) : V
      return yield key if @capacity_bytes == 0_i64
      found, value = fetch_if_present(key)
      return value.as(V) if found

      computed = yield key
      put(key, computed, cost: cost)
      computed
    end

    # Returns the cached value for `key` without modifying LRU order or stats.
    def peek(key : K) : V?
      return nil if @capacity_bytes == 0_i64
      @mutex.synchronize do
        if node = @entries[key]?
          return node.value
        end
      end
      nil
    end

    # Returns `true` if `key` is currently cached, without modifying LRU order
    # or stats.
    def has_key?(key : K) : Bool
      return false if @capacity_bytes == 0_i64
      @mutex.synchronize { @entries.has_key?(key) }
    end

    # Alias for `#has_key?`.
    def includes?(key : K) : Bool
      has_key?(key)
    end

    # Inserts or updates `key => value` with byte cost `cost` (or the inferred
    # weight when `cost` is `nil`). Returns `true` if the entry was admitted,
    # or `false` if the cache is disabled or `cost > capacity_bytes`.
    def put(key : K, value : V, cost : Int? = nil) : Bool
      entry_cost = cost ? cost.to_i64 : compute_cost(value)
      raise ArgumentError.new("cost must be non-negative, got #{entry_cost}") if entry_cost < 0_i64
      return false if @capacity_bytes == 0_i64

      if entry_cost > @capacity_bytes
        # Oversized entry: do not admit, and drop any stale value for this key.
        stale : {K, V}? = nil
        @mutex.synchronize do
          if existing = @entries.delete(key)
            unlink_locked(existing)
            used = @used_bytes.get(:relaxed) - existing.cost
            @used_bytes.set(used, :release)
            stale = {existing.key, existing.value} if @on_evict
          end
        end
        if (cb = @on_evict) && (entry = stale)
          cb.call(entry[0], entry[1])
        end
        return false
      end

      evicted : Array({K, V})? = nil
      @mutex.synchronize do
        used = @used_bytes.get(:relaxed)
        if existing = @entries[key]?
          old_value = existing.value
          used -= existing.cost
          existing.value = value
          existing.cost = entry_cost
          touch_locked(existing)

          if @on_evict
            should_notify = {% if V < Reference %} !old_value.same?(value) {% else %} true {% end %}
            if should_notify
              list = evicted || (evicted = [] of {K, V})
              list << {key, old_value}
            end
          end

          while used + entry_cost > @capacity_bytes && (head = @head) && !head.same?(existing)
            @entries.delete(head.key)
            unlink_locked(head)
            used -= head.cost
            @evictions.set(@evictions.get(:relaxed) + 1_i64, :relaxed)
            if @on_evict
              list = evicted || (evicted = [] of {K, V})
              list << {head.key, head.value}
            end
          end

          used += entry_cost
          @used_bytes.set(used, :release)
        else
          recycled : Node(K, V)? = nil
          while used + entry_cost > @capacity_bytes && (head = @head)
            @entries.delete(head.key)
            unlink_locked(head)
            used -= head.cost
            @evictions.set(@evictions.get(:relaxed) + 1_i64, :relaxed)
            if @on_evict
              list = evicted || (evicted = [] of {K, V})
              list << {head.key, head.value}
            end
            recycled ||= head
          end

          node = if r = recycled
                   r.key = key
                   r.value = value
                   r.cost = entry_cost
                   r
                 else
                   Node(K, V).new(key, value, entry_cost)
                 end
          @entries[key] = node
          append_locked(node)
          used += entry_cost
          @used_bytes.set(used, :release)
        end
      end

      if (cb = @on_evict) && evicted
        evicted.each { |k, v| cb.call(k, v) }
      end
      true
    end

    # Deletes `key` if present, returning its removed value (or `nil` if absent).
    def delete(key : K) : V?
      return nil if @capacity_bytes == 0_i64

      removed_entry : {K, V}? = nil
      @mutex.synchronize do
        if node = @entries.delete(key)
          unlink_locked(node)
          used = @used_bytes.get(:relaxed) - node.cost
          @used_bytes.set(used, :release)
          removed_entry = {node.key, node.value}
        end
      end

      if entry = removed_entry
        if cb = @on_evict
          cb.call(entry[0], entry[1])
        end
        return entry[1]
      end
      nil
    end

    # Removes all entries matching the predicate (useful for table or prefix
    # invalidation) and returns the number of entries removed.
    def delete_if(& : K, V -> Bool) : Int32
      return 0 if @capacity_bytes == 0_i64

      evicted : Array({K, V})? = nil
      removed = 0
      @mutex.synchronize do
        used = @used_bytes.get(:relaxed)
        node = @head
        while node
          next_node = node.next
          if yield node.key, node.value
            @entries.delete(node.key)
            unlink_locked(node)
            used -= node.cost
            removed += 1
            if @on_evict
              (evicted ||= [] of {K, V}) << {node.key, node.value}
            end
          end
          node = next_node
        end
        @used_bytes.set(used, :release) if removed > 0
      end

      if (cb = @on_evict) && evicted
        evicted.each { |k, v| cb.call(k, v) }
      end
      removed
    end

    # Removes all entries from the cache and resets `used_bytes` to `0`.
    def clear : Nil
      evicted : Array({K, V})? = nil
      @mutex.synchronize do
        if @on_evict && !@entries.empty?
          list = Array({K, V}).new(@entries.size)
          node = @head
          while node
            list << {node.key, node.value}
            node = node.next
          end
          evicted = list
        end
        @entries.clear
        @head = nil
        @tail = nil
        @used_bytes.set(0_i64, :release)
      end

      if (cb = @on_evict) && evicted
        evicted.each { |k, v| cb.call(k, v) }
      end
    end

    private def compute_cost(value : V) : Int64
      if fn = @weight_fn
        return fn.call(value)
      end
      if value.responds_to?(:bytesize)
        value.bytesize.to_i64
      elsif value.responds_to?(:size)
        value.size.to_i64
      else
        raise ArgumentError.new("Cannot infer byte cost for #{value.class}: pass explicit cost to #put or configure weight_fn")
      end
    end

    @[AlwaysInline]
    private def touch_locked(node : Node(K, V)) : Nil
      return if node.same?(@tail)
      unlink_locked(node)
      append_locked(node)
    end

    @[AlwaysInline]
    private def append_locked(node : Node(K, V)) : Nil
      node.prev = @tail
      node.next = nil
      if tail = @tail
        tail.next = node
      else
        @head = node
      end
      @tail = node
    end

    @[AlwaysInline]
    private def unlink_locked(node : Node(K, V)) : Nil
      prev_n = node.prev
      next_n = node.next
      if prev_n
        prev_n.next = next_n
      else
        @head = next_n
      end
      if next_n
        next_n.prev = prev_n
      else
        @tail = prev_n
      end
      node.prev = nil
      node.next = nil
    end
  end
end
