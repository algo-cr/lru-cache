require "./spec_helper"

describe LruCache::ShardedByteCache do
  it "validates capacity_bytes and power-of-2 shard count" do
    expect_raises(ArgumentError) { LruCache::ShardedByteCache(String, Bytes).new(-1, shards: 4) }
    expect_raises(ArgumentError) { LruCache::ShardedByteCache(String, Bytes).new(1024, shards: 0) }
    expect_raises(ArgumentError) { LruCache::ShardedByteCache(String, Bytes).new(1024, shards: -4) }
    expect_raises(ArgumentError) { LruCache::ShardedByteCache(String, Bytes).new(1024, shards: 3) }
    expect_raises(ArgumentError) { LruCache::ShardedByteCache(String, Bytes).new(1024, shards: 6) }

    cache = LruCache::ShardedByteCache(String, Bytes).new(1000, shards: 16)
    cache.capacity_bytes.should eq(1000_i64)
    cache.shard_count.should eq(16)
    cache.enabled?.should be_true
    cache.empty?.should be_true
    cache.used_bytes.should eq(0_i64)
  end

  it "behaves identically to ByteCache when shards == 1" do
    cache = LruCache::ShardedByteCache(String, Bytes).new(100, shards: 1)
    cache.put("a", Bytes.new(40, 1_u8)).should be_true
    cache.put("b", Bytes.new(40, 2_u8)).should be_true
    cache.get("a").not_nil!.size.should eq(40)
    cache.put("c", Bytes.new(40, 3_u8)).should be_true # evicts "b"

    cache.has_key?("b").should be_false
    cache.has_key?("a").should be_true
    cache.has_key?("c").should be_true
    cache.used_bytes.should eq(80_i64)
    cache.evictions.should eq(1_i64)
    cache.hits.should eq(1_i64)
  end

  it "distributes keys across shards and respects total byte budget" do
    evicted = Atomic(Int64).new(0_i64)
    cache = LruCache::ShardedByteCache(String, Bytes).new(
      16 * 1024,
      shards: 16,
      on_evict: ->(_k : String, _v : Bytes) { evicted.add(1_i64, :relaxed); nil }
    )

    # Insert 500 entries of 100 bytes each (50_000 > 16_384)
    500.times do |i|
      cache.put("key-#{i}", Bytes.new(100, (i & 0xFF).to_u8)).should be_true
    end

    cache.used_bytes.should be <= cache.capacity_bytes
    cache.used_bytes.should be > (cache.capacity_bytes // 2)
    cache.evictions.should be > 0_i64
    evicted.get(:relaxed).should eq(cache.evictions)

    # Clear triggers on_evict for every remaining entry
    remaining = cache.size.to_i64
    prev_evicted = evicted.get(:relaxed)
    cache.clear
    cache.empty?.should be_true
    cache.used_bytes.should eq(0_i64)
    evicted.get(:relaxed).should eq(prev_evicted + remaining)
  end

  it "supports delete, delete_if prefix invalidation, fetch, peek, and stats across shards" do
    cache = LruCache::ShardedByteCache(String, String).new(64 * 1024, shards: 8)

    40.times do |i|
      cache.put("tbl1:#{i}", "value-#{i}")
      cache.put("tbl2:#{i}", "value-#{i}")
    end
    cache.size.should eq(80)

    cache.delete("tbl2:0").should eq("value-0")
    cache.size.should eq(79)
    cache.peek("tbl2:0").should be_nil

    removed = cache.delete_if { |k, _| k.starts_with?("tbl1:") }
    removed.should eq(40)
    cache.size.should eq(39)

    val = cache.fetch("computed:1") { "hello-sharded" }
    val.should eq("hello-sharded")
    cache.get?("computed:1").should eq("hello-sharded")
    cache.fetch_if_present("computed:1").should eq({true, "hello-sharded"})

    cache.hits.should eq(2_i64)
    cache.misses.should eq(1_i64)
    cache.hit_rate.should be_close(2.0 / 3.0, 1e-9)

    cache.reset_stats
    cache.hits.should eq(0_i64)
    cache.misses.should eq(0_i64)
    cache.evictions.should eq(0_i64)
  end

  it "operates cleanly in disabled mode (capacity_bytes == 0)" do
    cache = LruCache::ShardedByteCache(String, Bytes).new(0, shards: 8)
    cache.enabled?.should be_false
    cache.put("a", Bytes.new(10)).should be_false
    cache.get("a").should be_nil
    cache.fetch_if_present("a").should eq({false, nil})
    cache.fetch("a") { Bytes.new(5, 3_u8) }.size.should eq(5)
    cache.delete("a").should be_nil
    cache.delete_if { true }.should eq(0)
    cache.used_bytes.should eq(0_i64)
    cache.size.should eq(0)
    cache.empty?.should be_true
  end
end
