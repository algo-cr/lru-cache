require "./spec_helper"

describe LruCache::Cache do
  it "validates capacity and reports initial state" do
    expect_raises(ArgumentError) { LruCache::Cache(String, Int32).new(-1) }

    cache = LruCache::Cache(String, Int32).new(4)
    cache.capacity.should eq(4)
    cache.enabled?.should be_true
    cache.size.should eq(0)
    cache.empty?.should be_true
    cache.hits.should eq(0_i64)
    cache.misses.should eq(0_i64)
    cache.evictions.should eq(0_i64)
    cache.hit_rate.should eq(0.0)
  end

  it "evicts entries in strict LRU order" do
    cache = LruCache::Cache(String, Int32).new(3)
    cache.put("a", 1).should eq(1)
    cache.put("b", 2)
    cache.put("c", 3)
    cache.size.should eq(3)
    cache.empty?.should be_false

    # Adding "d" evicts LRU "a"
    cache.put("d", 4)
    cache.size.should eq(3)
    cache.evictions.should eq(1_i64)
    cache.has_key?("a").should be_false
    cache.includes?("b").should be_true
    cache.includes?("c").should be_true
    cache.includes?("d").should be_true
    cache.get("a").should be_nil
    cache.misses.should eq(1_i64)
  end

  it "handles capacity == 1 cleanly" do
    cache = LruCache::Cache(String, Int32).new(1)
    cache.put("a", 1)
    cache.get("a").should eq(1)
    cache.put("a", 10)
    cache.size.should eq(1)
    cache.evictions.should eq(0_i64)
    cache.get("a").should eq(10)

    cache.put("b", 2)
    cache.size.should eq(1)
    cache.evictions.should eq(1_i64)
    cache.get("a").should be_nil
    cache.get("b").should eq(2)
  end

  it "promotes entries to MRU on read (touch-on-read) and does not touch on peek" do
    cache = LruCache::Cache(String, Int32).new(3)
    cache.put("a", 1)
    cache.put("b", 2)
    cache.put("c", 3)

    # Peek "a" does not touch LRU order or stats
    cache.peek("a").should eq(1)
    cache.hits.should eq(0_i64)

    # Reading "a" promotes it to MRU; "b" becomes LRU
    cache.get("a").should eq(1)
    cache.get?("a").should eq(1)
    cache.hits.should eq(2_i64)

    cache.put("d", 4)
    cache.has_key?("b").should be_false
    cache.has_key?("a").should be_true
    cache.has_key?("c").should be_true
    cache.has_key?("d").should be_true
  end

  it "updates value and promotes to MRU on overwrite without incrementing evictions" do
    cache = LruCache::Cache(String, Int32).new(2)
    cache.put("a", 1)
    cache.put("b", 2)

    # Overwriting "a" promotes it past "b"
    cache.put("a", 100)
    cache.evictions.should eq(0_i64)
    cache.size.should eq(2)

    # Inserting "c" evicts "b", not "a"
    cache.put("c", 3)
    cache.evictions.should eq(1_i64)
    cache.get("b").should be_nil
    cache.get("a").should eq(100)
    cache.get("c").should eq(3)
  end

  it "distinguishes cached nil from cache miss via fetch_if_present and fetch" do
    cache = LruCache::Cache(String, String?).new(4)

    cache.fetch_if_present("missing").should eq({false, nil})
    cache.misses.should eq(1_i64)

    cache.put("absent_sidecar", nil)
    cache.fetch_if_present("absent_sidecar").should eq({true, nil})
    cache.hits.should eq(1_i64)

    computed = 0
    val = cache.fetch("absent_sidecar") do
      computed += 1
      "should-not-run"
    end
    val.should be_nil
    computed.should eq(0)
    cache.hits.should eq(2_i64)

    val2 = cache.fetch("fresh") do |k|
      computed += 1
      "computed:#{k}"
    end
    val2.should eq("computed:fresh")
    computed.should eq(1)
    cache.get("fresh").should eq("computed:fresh")
  end

  it "computes fetch block outside the lock without deadlocking on re-entrant access" do
    cache = LruCache::Cache(String, Int32).new(4)
    cache.put("seed", 41)

    result = cache.fetch("derived") do
      (cache.get("seed") || 0) + 1
    end
    result.should eq(42)
    cache.get("derived").should eq(42)
  end

  it "operates as a no-op when capacity == 0 (disabled mode)" do
    evicted = [] of {String, Int32}
    cache = LruCache::Cache(String, Int32).new(0, on_evict: ->(k : String, v : Int32) { evicted << {k, v}; nil })

    cache.enabled?.should be_false
    cache.capacity.should eq(0)
    cache.put("a", 1).should eq(1)
    cache.size.should eq(0)
    cache.empty?.should be_true
    cache.get("a").should be_nil
    cache.fetch_if_present("a").should eq({false, nil})
    cache.peek("a").should be_nil
    cache.has_key?("a").should be_false
    cache.delete("a").should be_nil
    cache.delete_if { true }.should eq(0)
    cache.fetch("x") { 99 }.should eq(99)
    cache.hits.should eq(0_i64)
    cache.misses.should eq(0_i64)
    cache.evictions.should eq(0_i64)
    evicted.should be_empty
  end

  it "invokes on_evict cleanly outside the lock on eviction, overwrite, delete, delete_if, and clear" do
    events = [] of {String, Int32, Int32}
    cache : LruCache::Cache(String, Int32)? = nil
    cb = ->(k : String, v : Int32) {
      # Re-entering cache.size inside on_evict proves the lock is not held!
      events << {k, v, cache.not_nil!.size}
      nil
    }
    c = LruCache::Cache(String, Int32).new(2, on_evict: cb)
    cache = c

    c.put("a", 1)
    c.put("b", 2)
    events.should be_empty

    # Overwrite triggers on_evict with displaced value
    c.put("a", 10)
    events.should eq([{"a", 1, 2}])
    events.clear

    # Capacity eviction triggers on_evict for LRU ("b")
    c.put("c", 3)
    events.should eq([{"b", 2, 2}])
    events.clear

    # delete triggers on_evict
    c.delete("a").should eq(10)
    c.delete("nonexistent").should be_nil
    events.should eq([{"a", 10, 1}])
    events.clear

    # delete_if triggers on_evict
    c.put("prefix:1", 11)
    c.delete_if { |k, _| k.starts_with?("prefix:") }.should eq(1)
    events.should eq([{"prefix:1", 11, 1}])
    events.clear

    # clear triggers on_evict for remaining entries
    c.clear
    events.should eq([{"c", 3, 0}])
    c.empty?.should be_true
  end

  it "supports block initializer for on_evict" do
    evicted = [] of String
    cache = LruCache::Cache(String, Int32).new(1) do |k, _v|
      evicted << k
    end
    cache.put("x", 1)
    cache.put("y", 2)
    evicted.should eq(["x"])
  end

  it "tracks hits, misses, evictions, hit_rate, and reset_stats accurately" do
    cache = LruCache::Cache(Int32, Int32).new(2)
    cache.put(1, 10)
    cache.put(2, 20)
    cache.put(3, 30) # evicts 1

    cache.get(2).should eq(20) # hit
    cache.get(3).should eq(30) # hit
    cache.get(1).should be_nil # miss
    cache.get(9).should be_nil # miss

    cache.hits.should eq(2_i64)
    cache.misses.should eq(2_i64)
    cache.evictions.should eq(1_i64)
    cache.hit_rate.should be_close(0.5, 1e-9)

    cache.reset_stats
    cache.hits.should eq(0_i64)
    cache.misses.should eq(0_i64)
    cache.evictions.should eq(0_i64)
    cache.hit_rate.should eq(0.0)
    cache.size.should eq(2)
  end
end
