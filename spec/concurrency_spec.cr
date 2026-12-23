require "./spec_helper"

describe "LruCache concurrency" do
  it "handles concurrent multi-fiber operations on Cache safely" do
    evicted = Atomic(Int64).new(0_i64)
    cache = LruCache::Cache(Int32, Int32).new(
      64,
      on_evict: ->(_k : Int32, _v : Int32) { evicted.add(1_i64, :relaxed); nil }
    )

    fibers = 8
    ops_per_fiber = 500
    done = Channel(Nil).new(fibers)
    errors = Channel(Exception).new(fibers)

    fibers.times do |f|
      spawn do
        begin
          ops_per_fiber.times do |i|
            key = (f * 31 + i) % 128
            case i % 6
            when 0, 1
              cache.put(key, i)
            when 2, 3
              cache.get(key)
            when 4
              cache.fetch(key) { |k| k * 2 }
            else
              if i % 30 == 5
                cache.delete_if { |k, _| k % 16 == f }
              else
                cache.delete(key)
              end
            end
            Fiber.yield if (i & 0x1F) == 0
          end
        rescue ex
          errors.send(ex)
        ensure
          done.send(nil)
        end
      end
    end

    fibers.times { done.receive }

    select
    when ex = errors.receive
      fail("Concurrent Cache fiber raised #{ex.class}: #{ex.message}")
    else
    end

    cache.size.should be <= cache.capacity
    cache.clear
    cache.empty?.should be_true
    evicted.get(:acquire).should be > 0_i64
  end

  it "handles concurrent multi-fiber operations on ByteCache and ShardedByteCache safely" do
    byte_cache = LruCache::ByteCache(Int32, Bytes).new(8 * 1024)
    sharded = LruCache::ShardedByteCache(Int32, Bytes).new(16 * 1024, shards: 8)
    payloads = Array(Bytes).new(8) { |i| Bytes.new((i + 1) * 64, i.to_u8) }

    [byte_cache, sharded].each do |cache|
      fibers = 8
      done = Channel(Nil).new(fibers)
      errors = Channel(Exception).new(fibers)

      fibers.times do |f|
        spawn do
          begin
            400.times do |i|
              key = (f * 17 + i) % 160
              payload = payloads[i & 7]
              case i % 5
              when 0, 1
                cache.put(key, payload)
              when 2, 3
                cache.get(key)
              else
                if i % 40 == 4
                  cache.delete_if { |k, _| (k & 7) == f }
                else
                  cache.delete(key)
                end
              end
              Fiber.yield if (i & 0x1F) == 0
            end
          rescue ex
            errors.send(ex)
          ensure
            done.send(nil)
          end
        end
      end

      fibers.times { done.receive }

      select
      when ex = errors.receive
        fail("Concurrent byte cache fiber raised #{ex.class}: #{ex.message}")
      else
      end

      cache.used_bytes.should be >= 0_i64
      cache.used_bytes.should be <= cache.capacity_bytes
      cache.clear
      cache.used_bytes.should eq(0_i64)
      cache.empty?.should be_true
    end
  end

  {% if flag?(:execution_context) %}
    it "handles true parallel OS-thread stress on Cache under ExecutionContext::Parallel" do
      ctx = Fiber::ExecutionContext::Parallel.new("lru-cache-parallel", maximum: 4)
      evicted = Atomic(Int64).new(0_i64)
      cache = LruCache::Cache(Int32, Int32).new(
        128,
        on_evict: ->(_k : Int32, _v : Int32) { evicted.add(1_i64, :relaxed); nil }
      )

      workers = 4
      done = Channel(Nil).new(workers)
      errors = Channel(Exception).new(workers)

      workers.times do |w|
        ctx.spawn do
          begin
            2_500.times do |i|
              key = (w * 53 + i) % 256
              case i & 7
              when 0, 1, 2
                cache.put(key, w * 10_000 + i)
              when 3, 4, 5
                cache.get(key)
              when 6
                cache.fetch(key) { |k| k + 1 }
              else
                if (i & 0x7F) == 7
                  cache.delete_if { |k, _| (k & 3) == w }
                else
                  cache.delete(key)
                end
              end
            end
          rescue ex
            errors.send(ex)
          ensure
            done.send(nil)
          end
        end
      end

      workers.times { done.receive }

      select
      when ex = errors.receive
        fail("Parallel Cache worker raised #{ex.class}: #{ex.message}")
      else
      end

      cache.size.should be <= cache.capacity
      (cache.hits + cache.misses).should be > 0_i64
      cache.clear
      cache.empty?.should be_true
      evicted.get(:acquire).should be > 0_i64
    end

    it "handles true parallel OS-thread stress on ByteCache and ShardedByteCache under ExecutionContext::Parallel" do
      ctx = Fiber::ExecutionContext::Parallel.new("lru-byte-cache-parallel", maximum: 4)
      payloads = Array(Bytes).new(8) { |i| Bytes.new((i + 1) * 128, i.to_u8) }

      evicted_bc = Atomic(Int64).new(0_i64)
      bc = LruCache::ByteCache(Int32, Bytes).new(
        32 * 1024,
        on_evict: ->(_k : Int32, _v : Bytes) { evicted_bc.add(1_i64, :relaxed); nil }
      )

      evicted_sc = Atomic(Int64).new(0_i64)
      sc = LruCache::ShardedByteCache(Int32, Bytes).new(
        64 * 1024,
        shards: 16,
        on_evict: ->(_k : Int32, _v : Bytes) { evicted_sc.add(1_i64, :relaxed); nil }
      )

      [bc, sc].each do |cache|
        workers = 4
        done = Channel(Nil).new(workers)
        errors = Channel(Exception).new(workers)

        workers.times do |w|
          ctx.spawn do
            begin
              2_500.times do |i|
                key = (w * 79 + i) % 300
                payload = payloads[i & 7]
                case i & 7
                when 0, 1, 2
                  cache.put(key, payload)
                when 3, 4, 5
                  cache.get(key)
                when 6
                  cache.fetch(key) { payload }
                else
                  if (i & 0x7F) == 7
                    cache.delete_if { |k, _| (k & 7) == w }
                  else
                    cache.delete(key)
                  end
                end
              end
            rescue ex
              errors.send(ex)
            ensure
              done.send(nil)
            end
          end
        end

        workers.times { done.receive }

        select
        when ex = errors.receive
          fail("Parallel byte cache worker raised #{ex.class}: #{ex.message}")
        else
        end

        cache.used_bytes.should be >= 0_i64
        cache.used_bytes.should be <= cache.capacity_bytes
        (cache.hits + cache.misses).should be > 0_i64
        cache.clear
        cache.used_bytes.should eq(0_i64)
        cache.empty?.should be_true
      end

      evicted_bc.get(:acquire).should be > 0_i64
      evicted_sc.get(:acquire).should be > 0_i64
    end
  {% end %}
end
