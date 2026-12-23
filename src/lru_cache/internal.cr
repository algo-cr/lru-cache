module LruCache
  # :nodoc:
  HASH_SEED = begin
    rng = Random.new
    (rng.next_u.to_u64 << 32) | rng.next_u.to_u64
  end

  # :nodoc:
  # High-quality 64-bit hash with full avalanche across both low bits (bucket
  # indexing) and high bits (shard selection in `ShardedByteCache`).
  @[AlwaysInline]
  def self.fast_hash(key : K) : UInt64 forall K
    {% if K == Int8 || K == Int16 || K == Int32 || K == Int64 || K == UInt8 || K == UInt16 || K == UInt32 || K == UInt64 %}
      x = key.to_u64! ^ HASH_SEED
      x = (x ^ (x >> 30)) &* 0xbf58476d1ce4e5b9_u64
      x = (x ^ (x >> 27)) &* 0x94d049bb133111eb_u64
      x ^ (x >> 31)
    {% elsif K == Tuple(UInt64, UInt64) %}
      x = ((key[0] ^ HASH_SEED) &* 0x9e3779b97f4a7c15_u64) ^ key[1]
      x = (x ^ (x >> 30)) &* 0xbf58476d1ce4e5b9_u64
      x = (x ^ (x >> 27)) &* 0x94d049bb133111eb_u64
      x ^ (x >> 31)
    {% else %}
      h = key.hash.to_u64
      h ^= h >> 33
      h &*= 0xff51afd7ed558ccd_u64
      h ^= h >> 33
      h
    {% end %}
  end

  # :nodoc:
  # Lightweight TTAS spin-then-yield lock tailored for sub-10ns non-blocking
  # cache critical sections. Avoids fiber descheduling / Waiter allocation on
  # brief multi-thread collisions while still yielding cleanly under prolonged
  # contention or fiber-yielding `delete_if` callbacks.
  struct FastLock
    def initialize
      @state = Atomic(UInt32).new(0_u32)
    end

    @[AlwaysInline]
    def synchronize(&)
      lock
      begin
        yield
      ensure
        unlock
      end
    end

    @[AlwaysInline]
    def lock : Nil
      _, ok = @state.compare_and_set(0_u32, 1_u32, :acquire, :relaxed)
      return if ok
      lock_slow
    end

    @[AlwaysInline]
    def unlock : Nil
      @state.set(0_u32, :release)
    end

    @[NoInline]
    private def lock_slow : Nil
      spins = 0
      loop do
        while @state.get(:relaxed) != 0_u32
          if spins < 256
            {% if flag?(:aarch64) %}
              asm("isb" ::: "volatile")
            {% else %}
              Intrinsics.pause
            {% end %}
            spins += 1
          else
            Fiber.yield
            spins = 0
          end
        end
        _, ok = @state.compare_and_set(0_u32, 1_u32, :acquire, :relaxed)
        return if ok
      end
    end
  end
end
