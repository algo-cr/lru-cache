require "./internal"

module LruCache
  # Thread-safe, O(1) entry-count-bounded LRU cache backed by a contiguous
  # array-indexed intrusive doubly-linked list and an intrusive chained hash
  # table (zero per-node heap allocations).
  #
  # All operations are thread-safe under both single-thread fiber concurrency
  # and multi-threaded `-Dexecution_context`. Hit, miss, and eviction counters
  # use `Atomic(Int64)` for lock-free observability.
  #
  # Setting `capacity` to `0` puts the cache in disabled (no-op) mode where
  # lookups always miss and writes are ignored.
  #
  # When `on_evict` is provided, it is always invoked *outside* the internal
  # lock whenever an entry leaves the cache: on capacity eviction, key
  # overwrite (with the displaced value), `delete`, `delete_if`, or `clear`.
  #
  # ```
  # cache = LruCache::Cache(String, String?).new(1024)
  # cache.put("present", "value")
  # cache.put("absent", nil)
  # cache.fetch_if_present("absent") # => {true, nil}
  # cache.fetch("lazy") { |k| "computed:#{k}" }
  # ```
  class Cache(K, V)
    private struct Slot(K, V)
      property hash : UInt32
      property prev : Int32
      property next : Int32
      property hnext : Int32
      property key : K
      property value : V

      def initialize(@hash : UInt32, @prev : Int32, @next : Int32, @hnext : Int32, @key : K, @value : V)
      end
    end

    # Maximum number of entries retained by this cache (`0` disables caching).
    getter capacity : Int32

    @lock = FastLock.new
    @slots : Pointer(Slot(K, V)) = Pointer(Slot(K, V)).null
    @slots_cap : Int32 = 0
    @slots_len : Int32 = 0
    @free_head : Int32 = -1
    @buckets : Pointer(Int32) = Pointer(Int32).null
    @bucket_mask : UInt64 = 0_u64
    @bucket_cap : Int32 = 0
    @size : Int32 = 0
    @head : Int32 = -1 # LRU (oldest)
    @tail : Int32 = -1 # MRU (most recent)
    @hits = Atomic(Int64).new(0_i64)
    @misses = Atomic(Int64).new(0_i64)
    @evictions = Atomic(Int64).new(0_i64)
    @on_evict : Proc(K, V, Nil)?

    # Creates a new LRU cache holding at most *capacity* entries (`0` disables
    # caching). Raises `ArgumentError` if *capacity* is negative.
    #
    # When *on_evict* is given, it is called outside the internal lock whenever
    # an entry is evicted, overwritten, deleted, or cleared.
    def initialize(@capacity : Int32, @on_evict : Proc(K, V, Nil)? = nil)
      raise ArgumentError.new("capacity must be non-negative, got #{@capacity}") if @capacity < 0
    end

    # Creates a new LRU cache with a block-form *on_evict* callback.
    #
    # ```
    # evicted = [] of String
    # cache = LruCache::Cache(String, Int32).new(2) { |k, _v| evicted << k }
    # cache.put("a", 1)
    # cache.put("b", 2)
    # cache.put("c", 3) # evicts "a"
    # ```
    def self.new(capacity : Int32, &on_evict : K, V -> Nil)
      new(capacity, on_evict: on_evict)
    end

    # Returns `true` when `capacity > 0`.
    def enabled? : Bool
      @capacity > 0
    end

    # Current number of cached entries.
    def size : Int32
      @lock.synchronize { @size }
    end

    # Returns `true` if the cache holds no entries.
    def empty? : Bool
      @lock.synchronize { @size == 0 }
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
      @lock.synchronize do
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
      h32 = LruCache.fast_hash(key).to_u32!
      @lock.synchronize do
        idx = find_slot_locked(key, h32)
        if idx >= 0
          touch_locked(idx)
          @hits.set(@hits.get(:relaxed) + 1_i64, :relaxed)
          return {true, (@slots + idx).value.value}
        end
        @misses.set(@misses.get(:relaxed) + 1_i64, :relaxed)
      end
      {false, nil}
    end

    # Looks up `key`, promoting it to MRU on hit, or returns `nil` on miss.
    def get(key : K) : V?
      return nil if @capacity == 0
      h32 = LruCache.fast_hash(key).to_u32!
      @lock.synchronize do
        idx = find_slot_locked(key, h32)
        if idx >= 0
          touch_locked(idx)
          @hits.set(@hits.get(:relaxed) + 1_i64, :relaxed)
          return (@slots + idx).value.value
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
      h32 = LruCache.fast_hash(key).to_u32!
      @lock.synchronize do
        idx = find_slot_locked(key, h32)
        return (@slots + idx).value.value if idx >= 0
      end
      nil
    end

    # Returns `true` if `key` is currently cached, without modifying LRU order
    # or stats.
    def has_key?(key : K) : Bool
      return false if @capacity == 0
      h32 = LruCache.fast_hash(key).to_u32!
      @lock.synchronize { find_slot_locked(key, h32) >= 0 }
    end

    # Alias for `#has_key?`.
    def includes?(key : K) : Bool
      has_key?(key)
    end

    # Inserts or updates `key => value` at the MRU tail, evicting the LRU head
    # if at capacity. Returns `value`.
    def put(key : K, value : V) : V
      return value if @capacity == 0

      h32 = LruCache.fast_hash(key).to_u32!
      evicted_entry : {K, V}? = nil
      @lock.synchronize do
        existing = find_slot_locked(key, h32)
        if existing >= 0
          slot_ptr = @slots + existing
          old_value = slot_ptr.value.value
          slot_ptr.value.value = value
          touch_locked(existing)
          if @on_evict
            {% if V < Reference %}
              evicted_entry = {key, old_value} unless old_value.same?(value)
            {% else %}
              evicted_entry = {key, old_value}
            {% end %}
          end
        elsif @size >= @capacity && @head >= 0
          sptr = @slots
          evict_idx = @head
          evict_ptr = sptr + evict_idx
          remove_bucket_locked(evict_idx, evict_ptr.value.hash)
          @evictions.set(@evictions.get(:relaxed) + 1_i64, :relaxed)
          evicted_entry = {evict_ptr.value.key, evict_ptr.value.value} if @on_evict

          bptr = @buckets + (h32.to_u64 & @bucket_mask).to_i32
          old_bhead = bptr.value - 1
          bptr.value = evict_idx + 1

          # Rotate evicted head directly to MRU tail in place
          next_idx = evict_ptr.value.next
          if next_idx >= 0
            @head = next_idx
            (sptr + next_idx).value.prev = -1
            tail_idx = @tail
            (sptr + tail_idx).value.next = evict_idx
            evict_ptr.value = Slot(K, V).new(h32, tail_idx, -1, old_bhead, key, value)
            @tail = evict_idx
          else
            evict_ptr.value = Slot(K, V).new(h32, -1, -1, old_bhead, key, value)
          end
        else
          ensure_bucket_capacity_locked(@size + 1)
          idx = alloc_slot_locked
          bptr = @buckets + (h32.to_u64 & @bucket_mask).to_i32
          old_bhead = bptr.value - 1
          bptr.value = idx + 1
          (@slots + idx).value = Slot(K, V).new(h32, -1, -1, old_bhead, key, value)
          append_locked(idx)
          @size += 1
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

      h32 = LruCache.fast_hash(key).to_u32!
      removed_entry : {K, V}? = nil
      @lock.synchronize do
        idx = find_slot_locked(key, h32)
        if idx >= 0
          slot_ptr = @slots + idx
          removed_entry = {slot_ptr.value.key, slot_ptr.value.value}
          remove_bucket_locked(idx, slot_ptr.value.hash)
          unlink_locked(idx)
          free_slot_locked(idx)
          @size -= 1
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
      @lock.synchronize do
        idx = @head
        while idx >= 0
          slot_ptr = @slots + idx
          next_idx = slot_ptr.value.next
          k = slot_ptr.value.key
          v = slot_ptr.value.value
          if yield k, v
            remove_bucket_locked(idx, slot_ptr.value.hash)
            unlink_locked(idx)
            free_slot_locked(idx)
            @size -= 1
            removed += 1
            if @on_evict
              (evicted ||= [] of {K, V}) << {k, v}
            end
          end
          idx = next_idx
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
      @lock.synchronize do
        if @on_evict && @size > 0
          list = Array({K, V}).new(@size)
          idx = @head
          while idx >= 0
            slot = @slots[idx]
            list << {slot.key, slot.value}
            idx = slot.next
          end
          evicted = list
        end
        @buckets.clear(@bucket_cap) if @bucket_cap > 0
        @slots.clear(@slots_len) if @slots_len > 0
        @slots_len = 0
        @free_head = -1
        @size = 0
        @head = -1
        @tail = -1
      end

      if (cb = @on_evict) && evicted
        evicted.each { |k, v| cb.call(k, v) }
      end
    end

    @[AlwaysInline]
    private def find_slot_locked(key : K, h32 : UInt32) : Int32
      return -1 if @size == 0
      entry = @buckets[(h32.to_u64 & @bucket_mask).to_i32]
      return -1 if entry == 0
      sptr = @slots
      idx = entry - 1
      loop do
        slot_ptr = sptr + idx
        return idx if slot_ptr.value.hash == h32 && slot_ptr.value.key == key
        idx = slot_ptr.value.hnext
        return -1 if idx < 0
      end
    end

    @[AlwaysInline]
    private def remove_bucket_locked(slot_idx : Int32, h32 : UInt32) : Nil
      bptr = @buckets + (h32.to_u64 & @bucket_mask).to_i32
      head = bptr.value - 1
      sptr = @slots
      if head == slot_idx
        bptr.value = (sptr + slot_idx).value.hnext + 1
        return
      end
      prev = head
      while prev >= 0
        curr = (sptr + prev).value.hnext
        if curr == slot_idx
          (sptr + prev).value.hnext = (sptr + slot_idx).value.hnext
          return
        end
        prev = curr
      end
    end

    @[AlwaysInline]
    private def ensure_bucket_capacity_locked(needed : Int32) : Nil
      if @bucket_cap == 0 || needed * 2 > @bucket_cap
        rehash_locked(needed)
      end
    end

    @[NoInline]
    private def rehash_locked(needed : Int32) : Nil
      new_cap = @bucket_cap == 0 ? 16 : @bucket_cap << 1
      while needed * 2 > new_cap
        new_cap <<= 1
      end
      new_buckets = Pointer(Int32).malloc(new_cap)
      new_mask = (new_cap - 1).to_u64
      sptr = @slots
      idx = @head
      while idx >= 0
        slot_ptr = sptr + idx
        bptr = new_buckets + (slot_ptr.value.hash.to_u64 & new_mask).to_i32
        slot_ptr.value.hnext = bptr.value - 1
        bptr.value = idx + 1
        idx = slot_ptr.value.next
      end
      @buckets = new_buckets
      @bucket_cap = new_cap
      @bucket_mask = new_mask
    end

    @[AlwaysInline]
    private def alloc_slot_locked : Int32
      if @free_head >= 0
        idx = @free_head
        @free_head = @slots[idx].next
        return idx
      end
      grow_slots_locked if @slots_len == @slots_cap
      idx = @slots_len
      @slots_len = idx + 1
      idx
    end

    @[NoInline]
    private def grow_slots_locked : Nil
      if @slots_cap == 0
        init_cap = @capacity < 16 ? @capacity : 16
        init_cap = 1 if init_cap < 1
        @slots = Pointer(Slot(K, V)).malloc(init_cap)
        @slots_cap = init_cap
      else
        old_cap = @slots_cap
        new_cap = old_cap << 1
        new_cap = @capacity if new_cap > @capacity
        @slots = @slots.realloc(new_cap)
        (@slots + old_cap).clear(new_cap - old_cap)
        @slots_cap = new_cap
      end
    end

    @[AlwaysInline]
    private def free_slot_locked(idx : Int32) : Nil
      ptr = @slots + idx
      ptr.clear(1)
      ptr.value.next = @free_head
      @free_head = idx
    end

    @[AlwaysInline]
    private def touch_locked(idx : Int32) : Nil
      return if idx == @tail
      sptr = @slots
      slot_ptr = sptr + idx
      prev_idx = slot_ptr.value.prev
      next_idx = slot_ptr.value.next
      if prev_idx >= 0
        (sptr + prev_idx).value.next = next_idx
      else
        @head = next_idx
      end
      (sptr + next_idx).value.prev = prev_idx

      tail_idx = @tail
      (sptr + tail_idx).value.next = idx
      slot_ptr.value.prev = tail_idx
      slot_ptr.value.next = -1
      @tail = idx
    end

    @[AlwaysInline]
    private def append_locked(idx : Int32) : Nil
      sptr = @slots
      slot_ptr = sptr + idx
      tail_idx = @tail
      slot_ptr.value.prev = tail_idx
      slot_ptr.value.next = -1
      if tail_idx >= 0
        (sptr + tail_idx).value.next = idx
      else
        @head = idx
      end
      @tail = idx
    end

    @[AlwaysInline]
    private def unlink_locked(idx : Int32) : Nil
      sptr = @slots
      slot_ptr = sptr + idx
      prev_idx = slot_ptr.value.prev
      next_idx = slot_ptr.value.next
      if prev_idx >= 0
        (sptr + prev_idx).value.next = next_idx
      else
        @head = next_idx
      end
      if next_idx >= 0
        (sptr + next_idx).value.prev = prev_idx
      else
        @tail = prev_idx
      end
      slot_ptr.value.prev = -1
      slot_ptr.value.next = -1
    end
  end
end
