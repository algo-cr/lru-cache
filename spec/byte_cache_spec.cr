require "./spec_helper"

private struct TableBlockKey
  getter table_id : UInt64
  getter block_offset : UInt64

  def initialize(@table_id : UInt64, @block_offset : UInt64)
  end

  def_equals_and_hash @table_id, @block_offset
end

describe LruCache::ByteCache do
  it "validates capacity_bytes and cost arguments" do
    expect_raises(ArgumentError) { LruCache::ByteCache(String, Bytes).new(-1) }

    cache = LruCache::ByteCache(String, Bytes).new(100)
    cache.capacity_bytes.should eq(100_i64)
    cache.enabled?.should be_true
    cache.used_bytes.should eq(0_i64)
    cache.size.should eq(0)
    cache.empty?.should be_true

    expect_raises(ArgumentError) { cache.put("bad", Bytes.new(4), cost: -5) }
  end

  it "infers byte cost from Bytes#size and String#bytesize by default" do
    bytes_cache = LruCache::ByteCache(String, Bytes).new(16)
    bytes_cache.put("a", Bytes.new(6, 1_u8)).should be_true
    bytes_cache.put("b", Bytes.new(10, 2_u8)).should be_true
    bytes_cache.used_bytes.should eq(16_i64)
    bytes_cache.size.should eq(2)

    str_cache = LruCache::ByteCache(String, String).new(10)
    str_cache.put("k", "héllo").should be_true # UTF-8 bytesize is 6
    str_cache.used_bytes.should eq(6_i64)
  end

  it "supports custom weight_fn and explicit per-put cost" do
    weighted = LruCache::ByteCache(String, Int32).new(100, weight_fn: ->(v : Int32) { v.to_i64 * 10_i64 })
    weighted.put("a", 4).should be_true
    weighted.put("b", 6).should be_true
    weighted.used_bytes.should eq(100_i64)

    # Explicit cost overrides weight_fn
    weighted.put("c", 999, cost: 50).should be_true
    weighted.used_bytes.should be <= 100_i64
    weighted.get("c").should eq(999)

    # Unweighted scalar without weight_fn or explicit cost raises ArgumentError
    raw = LruCache::ByteCache(String, Int32).new(100)
    expect_raises(ArgumentError) { raw.put("a", 42) }
    raw.put("a", 42, cost: 8).should be_true
    raw.used_bytes.should eq(8_i64)
  end

  it "evicts multiple LRU entries to satisfy byte budget and respects touch-on-read" do
    cache = LruCache::ByteCache(String, Bytes).new(100)
    cache.put("a", Bytes.new(30, 1_u8))
    cache.put("b", Bytes.new(30, 2_u8))
    cache.put("c", Bytes.new(30, 3_u8))
    cache.used_bytes.should eq(90_i64)

    # Touch "a" so LRU order is b, c, a
    cache.get("a").not_nil!.size.should eq(30)

    # Adding 70-byte entry requires evicting both "b" and "c" (30 + 30 freed -> 30 left + 70 = 100)
    cache.put("d", Bytes.new(70, 4_u8)).should be_true
    cache.used_bytes.should eq(100_i64)
    cache.size.should eq(2)
    cache.evictions.should eq(2_i64)
    cache.has_key?("b").should be_false
    cache.has_key?("c").should be_false
    cache.has_key?("a").should be_true
    cache.has_key?("d").should be_true
  end

  it "updates used_bytes accurately on overwrite (growing, shrinking, and zero-cost)" do
    cache = LruCache::ByteCache(String, Bytes).new(100)
    cache.put("a", Bytes.new(40, 1_u8))
    cache.put("b", Bytes.new(40, 2_u8))
    cache.used_bytes.should eq(80_i64)

    # Grow "a" from 40 to 70 -> must evict "b", must NOT evict "a" itself
    cache.put("a", Bytes.new(70, 3_u8)).should be_true
    cache.used_bytes.should eq(70_i64)
    cache.size.should eq(1)
    cache.evictions.should eq(1_i64)
    cache.get("a").not_nil![0].should eq(3_u8)
    cache.get("b").should be_nil

    # Shrink "a" from 70 to 20
    cache.put("a", Bytes.new(20, 4_u8)).should be_true
    cache.used_bytes.should eq(20_i64)
    cache.evictions.should eq(1_i64)

    # Zero-cost entry
    cache.put("z", Bytes.empty, cost: 0).should be_true
    cache.used_bytes.should eq(20_i64)
    cache.size.should eq(2)
  end

  it "rejects oversized entries without evicting existing entries, and drops stale value if key existed" do
    evicted = [] of String
    cache = LruCache::ByteCache(String, Bytes).new(
      100,
      on_evict: ->(k : String, _v : Bytes) { evicted << k; nil }
    )
    cache.put("a", Bytes.new(60, 1_u8)).should be_true
    cache.put("b", Bytes.new(40, 2_u8)).should be_true

    # New oversized key: rejected, neither "a" nor "b" is evicted
    cache.put("huge", Bytes.new(101, 9_u8)).should be_false
    cache.size.should eq(2)
    cache.used_bytes.should eq(100_i64)
    cache.evictions.should eq(0_i64)
    evicted.should be_empty

    # Existing key overwritten with oversized value: stale entry is removed so stale data is never served
    cache.put("a", Bytes.new(120, 8_u8)).should be_false
    cache.has_key?("a").should be_false
    cache.has_key?("b").should be_true
    cache.size.should eq(1)
    cache.used_bytes.should eq(40_i64)
    evicted.should eq(["a"])
  end

  it "operates cleanly in disabled mode (capacity_bytes == 0)" do
    evicted = 0
    cache = LruCache::ByteCache(String, Bytes).new(
      0,
      on_evict: ->(_k : String, _v : Bytes) { evicted += 1; nil }
    )
    cache.enabled?.should be_false
    cache.put("a", Bytes.new(10)).should be_false
    cache.get("a").should be_nil
    cache.fetch_if_present("a").should eq({false, nil})
    cache.fetch("a") { Bytes.new(4, 7_u8) }.size.should eq(4)
    cache.used_bytes.should eq(0_i64)
    cache.size.should eq(0)
    cache.delete("a").should be_nil
    cache.delete_if { true }.should eq(0)
    cache.clear
    evicted.should eq(0)
  end

  it "supports table and prefix invalidation via delete_if and updates used_bytes" do
    evicted = [] of TableBlockKey
    cache = LruCache::ByteCache(TableBlockKey, Bytes).new(
      1024,
      on_evict: ->(k : TableBlockKey, _v : Bytes) { evicted << k; nil }
    )

    cache.put(TableBlockKey.new(1_u64, 0_u64), Bytes.new(100))
    cache.put(TableBlockKey.new(1_u64, 4096_u64), Bytes.new(150))
    cache.put(TableBlockKey.new(2_u64, 0_u64), Bytes.new(200))
    cache.used_bytes.should eq(450_i64)
    cache.size.should eq(3)

    removed = cache.delete_if { |k, _| k.table_id == 1_u64 }
    removed.should eq(2)
    cache.size.should eq(1)
    cache.used_bytes.should eq(200_i64)
    cache.has_key?(TableBlockKey.new(1_u64, 0_u64)).should be_false
    cache.has_key?(TableBlockKey.new(2_u64, 0_u64)).should be_true
    evicted.map(&.table_id).should eq([1_u64, 1_u64])
  end

  it "invokes on_evict outside the lock on eviction, overwrite, delete, and clear" do
    seen = [] of {String, Int64}
    cache : LruCache::ByteCache(String, Bytes)? = nil
    c = LruCache::ByteCache(String, Bytes).new(
      100,
      on_evict: ->(k : String, _v : Bytes) {
        seen << {k, cache.not_nil!.used_bytes}
        nil
      }
    )
    cache = c

    c.put("a", Bytes.new(60))
    c.put("b", Bytes.new(40))
    c.put("c", Bytes.new(50)) # evicts "a"
    seen.should eq([{"a", 90_i64}])
    seen.clear

    c.delete("b").not_nil!.size.should eq(40)
    seen.should eq([{"b", 50_i64}])
    seen.clear

    c.clear
    seen.should eq([{"c", 0_i64}])
    c.used_bytes.should eq(0_i64)
    c.empty?.should be_true
  end

  it "supports fetch with hit/miss/eviction counters" do
    cache = LruCache::ByteCache(String, String).new(20)
    loads = 0
    v1 = cache.fetch("k1") do
      loads += 1
      "1234567890"
    end
    v1.should eq("1234567890")
    loads.should eq(1)

    v2 = cache.fetch("k1") do
      loads += 1
      "nope"
    end
    v2.should eq("1234567890")
    loads.should eq(1)

    cache.hits.should eq(1_i64)
    cache.misses.should eq(1_i64)
    cache.hit_rate.should be_close(0.5, 1e-9)
  end
end
