require "json"
require "../src/lru-cache"

# Benchmark suite for LruCache::Cache, LruCache::ByteCache, and LruCache::ShardedByteCache.
#
# Usage:
#   crystal build --release -Dexecution_context bench/benchmark.cr -o bin/benchmark
#   ./bin/benchmark           # human-readable output
#   ./bin/benchmark --json    # machine-readable JSON output
#   ./bin/benchmark --quick   # reduced iteration count for CI smoke checks

json_output = ARGV.includes?("--json")
quick_mode = ARGV.includes?("--quick")

iters = quick_mode ? 200_000 : 2_000_000
evict_iters = quick_mode ? 100_000 : 1_000_000
capacity_entries = 4096
entry_size = 256
capacity_bytes = capacity_entries.to_i64 * entry_size.to_i64
shards = 16

key_mask = capacity_entries - 1
payload = Bytes.new(entry_size, 0xAB_u8)

struct BenchResult
  include JSON::Serializable

  getter cache : String
  getter workload : String
  getter threads : Int32
  getter iterations : Int32
  getter elapsed_ms : Float64
  getter ops_per_sec : Float64
  getter ns_per_op : Float64

  def initialize(
    @cache : String,
    @workload : String,
    @threads : Int32,
    @iterations : Int32,
    @elapsed_ms : Float64,
    @ops_per_sec : Float64,
    @ns_per_op : Float64,
  )
  end
end

results = [] of BenchResult
sink = 0_i64

def record_bench(results : Array(BenchResult), cache_name : String, workload : String, threads : Int32, iterations : Int32, & : -> Nil) : Nil
  t0 = Time.instant
  yield
  elapsed = (Time.instant - t0).total_seconds
  ops_sec = iterations.to_f / elapsed
  ns_op = (elapsed * 1_000_000_000.0) / iterations
  results << BenchResult.new(
    cache: cache_name,
    workload: workload,
    threads: threads,
    iterations: iterations,
    elapsed_ms: (elapsed * 1000.0).round(3),
    ops_per_sec: ops_sec.round(1),
    ns_per_op: ns_op.round(2),
  )
end

# 1. LruCache::Cache(Int32, Int32)
cache = LruCache::Cache(Int32, Int32).new(capacity_entries)
capacity_entries.times { |i| cache.put(i, i) }

record_bench(results, "Cache", "get_hit", 1, iters) do
  i = 0
  while i < iters
    if v = cache.get(i & key_mask)
      sink &+= v.to_i64
    end
    i += 1
  end
end

record_bench(results, "Cache", "get_miss", 1, iters) do
  i = 0
  while i < iters
    if v = cache.get(capacity_entries + (i & key_mask))
      sink &+= v.to_i64
    end
    i += 1
  end
end

record_bench(results, "Cache", "put_evict", 1, evict_iters) do
  i = 0
  while i < evict_iters
    sink &+= cache.put(i, i).to_i64
    i += 1
  end
end

# 2. LruCache::ByteCache(Int32, Bytes)
byte_cache = LruCache::ByteCache(Int32, Bytes).new(capacity_bytes)
capacity_entries.times { |i| byte_cache.put(i, payload) }

record_bench(results, "ByteCache", "get_hit", 1, iters) do
  i = 0
  while i < iters
    if v = byte_cache.get(i & key_mask)
      sink &+= v.size.to_i64
    end
    i += 1
  end
end

record_bench(results, "ByteCache", "get_miss", 1, iters) do
  i = 0
  while i < iters
    if v = byte_cache.get(capacity_entries + (i & key_mask))
      sink &+= v.size.to_i64
    end
    i += 1
  end
end

record_bench(results, "ByteCache", "put_evict", 1, evict_iters) do
  i = 0
  while i < evict_iters
    sink &+= byte_cache.put(i, payload) ? 1_i64 : 0_i64
    i += 1
  end
end

# 3. LruCache::ShardedByteCache(Int32, Bytes) (16 shards)
sharded = LruCache::ShardedByteCache(Int32, Bytes).new(capacity_bytes, shards: shards)
capacity_entries.times { |i| sharded.put(i, payload) }

record_bench(results, "ShardedByteCache(#{shards})", "get_hit", 1, iters) do
  i = 0
  while i < iters
    if v = sharded.get(i & key_mask)
      sink &+= v.size.to_i64
    end
    i += 1
  end
end

record_bench(results, "ShardedByteCache(#{shards})", "get_miss", 1, iters) do
  i = 0
  while i < iters
    if v = sharded.get(capacity_entries + (i & key_mask))
      sink &+= v.size.to_i64
    end
    i += 1
  end
end

record_bench(results, "ShardedByteCache(#{shards})", "put_evict", 1, evict_iters) do
  i = 0
  while i < evict_iters
    sink &+= sharded.put(i, payload) ? 1_i64 : 0_i64
    i += 1
  end
end

{% if flag?(:execution_context) %}
  # 4. Multi-threaded parallel contention benchmark: ByteCache vs ShardedByteCache
  def bench_parallel(
    results : Array(BenchResult),
    label : String,
    target,
    ctx : Fiber::ExecutionContext::Parallel,
    threads : Int32,
    per_thread_ops : Int32,
    key_mask : Int32,
    payload : Bytes,
  ) : Int64
    mt_sink = Atomic(Int64).new(0_i64)
    record_bench(results, label, "parallel_80r_20w", threads, threads * per_thread_ops) do
      done = Channel(Nil).new(threads)
      threads.times do |t|
        ctx.spawn do
          local = 0_i64
          offset = t * 997
          i = 0
          while i < per_thread_ops
            k = (offset + i) & key_mask
            if (i % 5) == 0
              target.put(k, payload)
              local &+= 1_i64
            else
              if v = target.get(k)
                local &+= v.size.to_i64
              end
            end
            i += 1
          end
          mt_sink.add(local, :relaxed)
          done.send(nil)
        end
      end
      threads.times { done.receive }
    end
    mt_sink.get(:relaxed)
  end

  threads = 4
  per_thread_ops = quick_mode ? 50_000 : 500_000
  ctx = Fiber::ExecutionContext::Parallel.new("lru-bench-parallel", maximum: threads)

  # Use 2x headroom so all 4096 keys fit across all 16 shards without uneven eviction noise.
  mt_cap = capacity_bytes * 2_i64
  mt_bc = LruCache::ByteCache(Int32, Bytes).new(mt_cap)
  mt_sc = LruCache::ShardedByteCache(Int32, Bytes).new(mt_cap, shards: shards)
  capacity_entries.times do |i|
    mt_bc.put(i, payload)
    mt_sc.put(i, payload)
  end

  # Warm up all parallel OS worker threads before timing.
  warm_done = Channel(Nil).new(threads)
  threads.times do |t|
    ctx.spawn do
      5_000.times { |i| mt_sc.get((t * 1024 + i) & key_mask) }
      warm_done.send(nil)
    end
  end
  threads.times { warm_done.receive }

  sink &+= bench_parallel(results, "ByteCache", mt_bc, ctx, threads, per_thread_ops, key_mask, payload)
  sink &+= bench_parallel(results, "ShardedByteCache(#{shards})", mt_sc, ctx, threads, per_thread_ops, key_mask, payload)
{% end %}

# Prevent dead-code elimination
raise "impossible" if sink == -1_i64

if json_output
  payload_json = {
    "shard"            => "lru-cache",
    "version"          => LruCache::VERSION,
    "crystal"          => Crystal::VERSION,
    "capacity_entries" => capacity_entries,
    "capacity_bytes"   => capacity_bytes,
    "shards"           => shards,
    "quick_mode"       => quick_mode,
    "benchmarks"       => results,
  }
  puts payload_json.to_pretty_json
else
  puts "LruCache Benchmark (Crystal #{Crystal::VERSION}, entries=#{capacity_entries}, bytes=#{capacity_bytes}, quick=#{quick_mode})"
  puts "-" * 98
  printf "%-24s %-18s %7s %11s %14s %10s %10s\n", "Cache", "Workload", "Threads", "Iterations", "Ops/sec", "ns/op", "Total(ms)"
  puts "-" * 98
  results.each do |r|
    printf "%-24s %-18s %7d %11d %14.1f %10.2f %10.3f\n",
      r.cache, r.workload, r.threads, r.iterations, r.ops_per_sec, r.ns_per_op, r.elapsed_ms
  end
  puts "-" * 98
end
