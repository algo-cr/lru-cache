require "./internal"

module LruCache
  # Thread-safe, O(1) byte-budget-bounded (weighted) LRU cache backed by a
  # contiguous array-indexed intrusive doubly-linked list and an intrusive
  # chained hash table (zero per-node heap allocations).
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
  # All operations are thread-safe. When `on_evict` is provided, it is always
  # invoked *outside* the internal lock whenever an entry leaves the cache: on
  # capacity eviction, overwrite (with the displaced value), `delete`,
  # `delete_if`, or `clear`.
  #
  # ```
  # blocks = LruCache::ByteCache(Tuple(UInt64, UInt64), Bytes).new(32 * 1024 * 1024)
  # blocks.put({1_u64, 0_u64}, Bytes.new(4096))
  # blocks.get({1_u64, 0_u64}) # => Bytes of size 4096
  # blocks.delete_if { |k, _| k[0] == 1_u64 }
  # ```
  class ByteCache(K, V)
    private struct Slot(K, V)
      property cost : Int64
      property hash : UInt32
      property prev : Int32
      property next : Int32
      property hnext : Int32
      property key : K
      property value : V

      def initialize(@hash : UInt32, @cost : Int64, @prev : Int32, @next : Int32, @hnext : Int32, @key : K, @value : V)
      end
    end

    # Maximum total byte cost retained by this cache (`0` disables caching).
    getter capacity_bytes : Int64

    # Leading & trailing 128-byte cache-line padding so adjacent shards in
    # `ShardedByteCache` never suffer false sharing on Apple Silicon or x86.
    @_pad_head = uninitialized StaticArray(UInt64, 16)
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
    @used_bytes = Atomic(Int64).new(0_i64)
    @hits = Atomic(Int64).new(0_i64)
    @misses = Atomic(Int64).new(0_i64)
    @evictions = Atomic(Int64).new(0_i64)
    @weight_fn : Proc(V, Int64)?
    @on_evict : Proc(K, V, Nil)?
    @_pad_tail = uninitialized StaticArray(UInt64, 16)

    # Creates a new byte-bounded LRU cache with maximum budget *capacity_bytes*
    # (`0` disables caching). Raises `ArgumentError` if *capacity_bytes* is
    # negative.
    #
    # Optionally accepts *weight_fn* to compute entry byte costs and *on_evict*
    # invoked outside the internal lock whenever an entry leaves the cache.
    def initialize(
      capacity_bytes : Int,
      @weight_fn : Proc(V, Int64)? = nil,
      @on_evict : Proc(K, V, Nil)? = nil,
    )
      cap = capacity_bytes.to_i64
      raise ArgumentError.new("capacity_bytes must be non-negative, got #{cap}") if cap < 0_i64
      @capacity_bytes = cap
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
    # or `{false, nil}` on miss.
    def fetch_if_present(key : K) : {Bool, V?}
      return {false, nil} if @capacity_bytes == 0_i64
      fetch_if_present_with_hash(key, LruCache.fast_hash(key))
    end

    # :nodoc:
    protected def fetch_if_present_with_hash(key : K, h : UInt64) : {Bool, V?}
      h32 = h.to_u32!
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
      return nil if @capacity_bytes == 0_i64
      get_with_hash(key, LruCache.fast_hash(key))
    end

    # :nodoc:
    protected def get_with_hash(key : K, h : UInt64) : V?
      h32 = h.to_u32!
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
    # value (if it fits within `capacity_bytes`), and returns it.
    def fetch(key : K, cost : Int? = nil, & : K -> V) : V
      return yield key if @capacity_bytes == 0_i64
      h = LruCache.fast_hash(key)
      found, value = fetch_if_present_with_hash(key, h)
      return value.as(V) if found

      computed = yield key
      put_with_hash(key, computed, cost, h)
      computed
    end

    # :nodoc:
    protected def fetch_with_hash(key : K, cost : Int?, h : UInt64, & : K -> V) : V
      found, value = fetch_if_present_with_hash(key, h)
      return value.as(V) if found

      computed = yield key
      put_with_hash(key, computed, cost, h)
      computed
    end

    # Returns the cached value for `key` without modifying LRU order or stats.
    def peek(key : K) : V?
      return nil if @capacity_bytes == 0_i64
      peek_with_hash(key, LruCache.fast_hash(key))
    end

    # :nodoc:
    protected def peek_with_hash(key : K, h : UInt64) : V?
      h32 = h.to_u32!
      @lock.synchronize do
        idx = find_slot_locked(key, h32)
        return (@slots + idx).value.value if idx >= 0
      end
      nil
    end

    # Returns `true` if `key` is currently cached, without modifying LRU order
    # or stats.
    def has_key?(key : K) : Bool
      return false if @capacity_bytes == 0_i64
      has_key_with_hash?(key, LruCache.fast_hash(key))
    end

    # :nodoc:
    protected def has_key_with_hash?(key : K, h : UInt64) : Bool
      h32 = h.to_u32!
      @lock.synchronize { find_slot_locked(key, h32) >= 0 }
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
      put_cost_with_hash(key, value, entry_cost, LruCache.fast_hash(key).to_u32!)
    end

    # :nodoc:
    protected def put_with_hash(key : K, value : V, cost : Int?, h : UInt64) : Bool
      entry_cost = cost ? cost.to_i64 : compute_cost(value)
      raise ArgumentError.new("cost must be non-negative, got #{entry_cost}") if entry_cost < 0_i64
      return false if @capacity_bytes == 0_i64
      put_cost_with_hash(key, value, entry_cost, h.to_u32!)
    end

    private def put_cost_with_hash(key : K, value : V, entry_cost : Int64, h32 : UInt32) : Bool
      if entry_cost > @capacity_bytes
        # Oversized entry: do not admit, and drop any stale value for this key.
        stale : {K, V}? = nil
        @lock.synchronize do
          existing = find_slot_locked(key, h32)
          if existing >= 0
            slot_ptr = @slots + existing
            stale = {slot_ptr.value.key, slot_ptr.value.value} if @on_evict
            used = @used_bytes.get(:relaxed) - slot_ptr.value.cost
            remove_bucket_locked(existing, slot_ptr.value.hash)
            unlink_locked(existing)
            free_slot_locked(existing)
            @size -= 1
            @used_bytes.set(used, :release)
          end
        end
        if (cb = @on_evict) && (entry = stale)
          cb.call(entry[0], entry[1])
        end
        return false
      end

      evicted : Array({K, V})? = nil
      @lock.synchronize do
        used = @used_bytes.get(:relaxed)
        existing = find_slot_locked(key, h32)
        if existing >= 0
          slot_ptr = @slots + existing
          old_value = slot_ptr.value.value
          old_cost = slot_ptr.value.cost
          slot_ptr.value.value = value
          touch_locked(existing)

          if @on_evict
            should_notify = {% if V < Reference %} !old_value.same?(value) {% else %} true {% end %}
            if should_notify
              list = evicted || (evicted = [] of {K, V})
              list << {key, old_value}
            end
          end

          if entry_cost != old_cost
            slot_ptr.value.cost = entry_cost
            used -= old_cost
            while used + entry_cost > @capacity_bytes && (head_idx = @head) >= 0 && head_idx != existing
              hptr = @slots + head_idx
              used -= hptr.value.cost
              remove_bucket_locked(head_idx, hptr.value.hash)
              unlink_locked(head_idx)
              @evictions.set(@evictions.get(:relaxed) + 1_i64, :relaxed)
              if @on_evict
                list = evicted || (evicted = [] of {K, V})
                list << {hptr.value.key, hptr.value.value}
              end
              free_slot_locked(head_idx)
              @size -= 1
            end
            used += entry_cost
            @used_bytes.set(used, :release)
          end
        elsif used + entry_cost > @capacity_bytes && (head_idx = @head) >= 0
          # Steady-state eviction path: fast-path single-eviction in-place head->tail rotation
          sptr = @slots
          hptr = sptr + head_idx
          used_after_first = used - hptr.value.cost
          if used_after_first + entry_cost <= @capacity_bytes
            remove_bucket_locked(head_idx, hptr.value.hash)
            @evictions.set(@evictions.get(:relaxed) + 1_i64, :relaxed)
            if @on_evict
              list = evicted || (evicted = [] of {K, V})
              list << {hptr.value.key, hptr.value.value}
            end

            bptr = @buckets + (h32.to_u64 & @bucket_mask).to_i32
            old_bhead = bptr.value - 1
            bptr.value = head_idx + 1

            next_idx = hptr.value.next
            if next_idx >= 0
              @head = next_idx
              (sptr + next_idx).value.prev = -1
              tail_idx = @tail
              (sptr + tail_idx).value.next = head_idx
              hptr.value = Slot(K, V).new(h32, entry_cost, tail_idx, -1, old_bhead, key, value)
              @tail = head_idx
            else
              hptr.value = Slot(K, V).new(h32, entry_cost, -1, -1, old_bhead, key, value)
            end
            new_used = used_after_first + entry_cost
            @used_bytes.set(new_used, :release) if new_used != used
          else
            # Multi-entry eviction loop
            recycled = -1
            while used + entry_cost > @capacity_bytes && (h_idx = @head) >= 0
              hp = sptr + h_idx
              used -= hp.value.cost
              remove_bucket_locked(h_idx, hp.value.hash)
              unlink_locked(h_idx)
              @evictions.set(@evictions.get(:relaxed) + 1_i64, :relaxed)
              if @on_evict
                list = evicted || (evicted = [] of {K, V})
                list << {hp.value.key, hp.value.value}
              end
              @size -= 1
              if recycled < 0
                recycled = h_idx
              else
                free_slot_locked(h_idx)
              end
            end
            idx = recycled >= 0 ? recycled : alloc_slot_locked
            bptr = @buckets + (h32.to_u64 & @bucket_mask).to_i32
            old_bhead = bptr.value - 1
            bptr.value = idx + 1
            (@slots + idx).value = Slot(K, V).new(h32, entry_cost, -1, -1, old_bhead, key, value)
            append_locked(idx)
            @size += 1
            used += entry_cost
            @used_bytes.set(used, :release)
          end
        else
          ensure_bucket_capacity_locked(@size + 1)
          idx = alloc_slot_locked
          bptr = @buckets + (h32.to_u64 & @bucket_mask).to_i32
          old_bhead = bptr.value - 1
          bptr.value = idx + 1
          (@slots + idx).value = Slot(K, V).new(h32, entry_cost, -1, -1, old_bhead, key, value)
          append_locked(idx)
          @size += 1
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
      delete_with_hash(key, LruCache.fast_hash(key))
    end

    # :nodoc:
    protected def delete_with_hash(key : K, h : UInt64) : V?
      h32 = h.to_u32!
      removed_entry : {K, V}? = nil
      @lock.synchronize do
        idx = find_slot_locked(key, h32)
        if idx >= 0
          slot_ptr = @slots + idx
          removed_entry = {slot_ptr.value.key, slot_ptr.value.value}
          used = @used_bytes.get(:relaxed) - slot_ptr.value.cost
          remove_bucket_locked(idx, slot_ptr.value.hash)
          unlink_locked(idx)
          free_slot_locked(idx)
          @size -= 1
          @used_bytes.set(used, :release)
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
      @lock.synchronize do
        used = @used_bytes.get(:relaxed)
        begin
          idx = @head
          while idx >= 0
            slot_ptr = @slots + idx
            next_idx = slot_ptr.value.next
            k = slot_ptr.value.key
            v = slot_ptr.value.value
            if yield k, v
              used -= slot_ptr.value.cost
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
        ensure
          @used_bytes.set(used, :release) if removed > 0
        end
      end

      if (cb = @on_evict) && evicted
        evicted.each { |k, v| cb.call(k, v) }
      end
      removed
    end

    # Removes all entries from the cache and resets `used_bytes` to `0`.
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
        @used_bytes.set(0_i64, :release)
      end

      if (cb = @on_evict) && evicted
        evicted.each { |k, v| cb.call(k, v) }
      end
    end

    @[AlwaysInline]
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
        @slots = Pointer(Slot(K, V)).malloc(16)
        @slots_cap = 16
      else
        old_cap = @slots_cap
        new_cap = old_cap << 1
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
