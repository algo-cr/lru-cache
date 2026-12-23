require "sync"

module LruCache
  # Thread-safe, O(1) entry-count-bounded LRU cache backed by an intrusive
  # doubly-linked list and a `Hash`.
  #
  # All operations are protected by `Sync::Mutex` (safe under both single-thread
  # fiber concurrency and multi-threaded `-Dexecution_context`). Hit, miss, and
  # eviction counters use `Atomic(Int64)` for lock-free observability.
  #
  # Setting `capacity` to `0` puts the cache in disabled (no-op) mode where
  # lookups always miss and writes are ignored.
  #
  # When `on_evict` is provided, it is always invoked *outside* the internal
  # lock whenever an entry leaves the cache: on capacity eviction, key
  # overwrite (with the displaced value), `delete`, `delete_if`, or `clear`.
  class Cache(K, V)
    private class Node(K, V)
      property key : K
      property value : V
      property prev : Node(K, V)? = nil
      property next : Node(K, V)? = nil

      def initialize(@key : K, @value : V)
      end
    end

    # Maximum number of entries retained by this cache (`0` disables caching).
    getter capacity : Int32

    @mutex = Sync::Mutex.new
    @entries : Hash(K, Node(K, V))
    @head : Node(K, V)? = nil # LRU (oldest)
    @tail : Node(K, V)? = nil # MRU (most recent)
    @hits = Atomic(Int64).new(0_i64)
    @misses = Atomic(Int64).new(0_i64)
    @evictions = Atomic(Int64).new(0_i64)
    @on_evict : Proc(K, V, Nil)?

    def initialize(@capacity : Int32, @on_evict : Proc(K, V, Nil)? = nil)
      raise ArgumentError.new("capacity must be non-negative, got #{@capacity}") if @capacity < 0
      @entries = Hash(K, Node(K, V)).new
    end

    def self.new(capacity : Int32, &on_evict : K, V -> Nil)
      new(capacity, on_evict: on_evict)
    end

    # Returns `true` when `capacity > 0`.
    def enabled? : Bool
      @capacity > 0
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
    # or `{false, nil}` on miss. Distinguishes a miss from a cached `nil` value
    # when `V` is nilable.
    def fetch_if_present(key : K) : {Bool, V?}
      return {false, nil} if @capacity == 0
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
      return nil if @capacity == 0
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
    # result, and returns it.
    def fetch(key : K, & : K -> V) : V
      return yield key if @capacity == 0
      found, value = fetch_if_present(key)
      return value.as(V) if found

      computed = yield key
      put(key, computed)
      computed
    end

    # Returns the cached value for `key` without modifying LRU order or stats.
    def peek(key : K) : V?
      return nil if @capacity == 0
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
      return false if @capacity == 0
      @mutex.synchronize { @entries.has_key?(key) }
    end

    # Alias for `#has_key?`.
    def includes?(key : K) : Bool
      has_key?(key)
    end

    # Inserts or updates `key => value` at the MRU tail, evicting the LRU head
    # if at capacity. Returns `value`.
    def put(key : K, value : V) : V
      return value if @capacity == 0

      evicted_entry : {K, V}? = nil
      @mutex.synchronize do
        if existing = @entries[key]?
          old_value = existing.value
          existing.value = value
          touch_locked(existing)
          if @on_evict
            {% if V < Reference %}
              evicted_entry = {key, old_value} unless old_value.same?(value)
            {% else %}
              evicted_entry = {key, old_value}
            {% end %}
          end
        else
          node : Node(K, V)
          if @entries.size >= @capacity && (head = @head)
            @entries.delete(head.key)
            unlink_locked(head)
            @evictions.set(@evictions.get(:relaxed) + 1_i64, :relaxed)
            evicted_entry = {head.key, head.value} if @on_evict
            # Reuse the evicted node to avoid heap allocation on steady-state evictions.
            head.key = key
            head.value = value
            node = head
          else
            node = Node(K, V).new(key, value)
          end

          @entries[key] = node
          append_locked(node)
        end
      end

      if (cb = @on_evict) && (entry = evicted_entry)
        cb.call(entry[0], entry[1])
      end
      value
    end

    # Deletes `key` if present, returning its removed value (or `nil` if absent).
    def delete(key : K) : V?
      return nil if @capacity == 0

      removed_entry : {K, V}? = nil
      @mutex.synchronize do
        if node = @entries.delete(key)
          unlink_locked(node)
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

    # Removes all entries for which the block returns truthy and returns the
    # number of entries removed.
    def delete_if(& : K, V -> Bool) : Int32
      return 0 if @capacity == 0

      evicted : Array({K, V})? = nil
      removed = 0
      @mutex.synchronize do
        node = @head
        while node
          next_node = node.next
          if yield node.key, node.value
            @entries.delete(node.key)
            unlink_locked(node)
            removed += 1
            if @on_evict
              (evicted ||= [] of {K, V}) << {node.key, node.value}
            end
          end
          node = next_node
        end
      end

      if (cb = @on_evict) && evicted
        evicted.each { |k, v| cb.call(k, v) }
      end
      removed
    end

    # Removes all entries from the cache.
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
      end

      if (cb = @on_evict) && evicted
        evicted.each { |k, v| cb.call(k, v) }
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
