package store

import (
	"bytes"
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func allStores() []struct {
	name string
	new  func() Store
} {
	return []struct {
		name string
		new  func() Store
	}{
		{name: "ShardedStore", new: func() Store { return NewShardedStore() }},
	}
}

func TestStoreCRUDAndMultiKeys(t *testing.T) {
	for _, impl := range allStores() {
		t.Run(impl.name, func(t *testing.T) {
			s := impl.new()

			if val, ok := s.Get("missing"); ok || val != nil {
				t.Fatalf("Get(missing) = (%v, %v), want (nil, false)", val, ok)
			}

			s.Set("a", []byte("hello"))
			s.Set("empty", []byte{})
			s.Set("bin", []byte("x\r\ny\x00z"))

			if val, ok := s.Get("a"); !ok || !bytes.Equal(val, []byte("hello")) {
				t.Fatalf("Get(a) = (%q, %v), want (\"hello\", true)", val, ok)
			}
			if val, ok := s.Get("empty"); !ok || len(val) != 0 {
				t.Fatalf("Get(empty) = (%v, %v), want ([], true)", val, ok)
			}
			if val, ok := s.Get("bin"); !ok || !bytes.Equal(val, []byte("x\r\ny\x00z")) {
				t.Fatalf("Get(bin) = (%q, %v), want binary payload", val, ok)
			}

			// Overwrite existing key.
			s.Set("a", []byte("world"))
			if val, ok := s.Get("a"); !ok || !bytes.Equal(val, []byte("world")) {
				t.Fatalf("Get(a) after overwrite = (%q, %v), want (\"world\", true)", val, ok)
			}

			// Exists counts duplicates for existing keys (matching real Redis).
			if got := s.Exists([]string{"a", "a", "empty", "missing"}); got != 3 {
				t.Fatalf("Exists = %d, want 3", got)
			}

			// Del deletes each existing key once even if repeated in input.
			if got := s.Del([]string{"a", "a", "missing", "empty"}); got != 2 {
				t.Fatalf("Del = %d, want 2", got)
			}
			if got := s.Del([]string{"a"}); got != 0 {
				t.Fatalf("second Del(a) = %d, want 0", got)
			}
			if got := s.Exists([]string{"a", "empty", "bin"}); got != 1 {
				t.Fatalf("Exists after Del = %d, want 1", got)
			}
			if _, ok := s.Get("a"); ok {
				t.Fatalf("Get(a) after Del returned ok=true, want false")
			}
		})
	}
}

func TestStoreByteSliceIsolation(t *testing.T) {
	for _, impl := range allStores() {
		t.Run(impl.name, func(t *testing.T) {
			s := impl.new()

			in := []byte("original")
			s.Set("k", in)
			// Mutating caller's input slice must not corrupt stored data.
			in[0] = 'X'

			got1, ok := s.Get("k")
			if !ok || !bytes.Equal(got1, []byte("original")) {
				t.Fatalf("stored value corrupted by input mutation: %q", got1)
			}

			// Mutating returned slice must not corrupt stored data.
			got1[0] = 'Y'
			got2, ok := s.Get("k")
			if !ok || !bytes.Equal(got2, []byte("original")) {
				t.Fatalf("stored value corrupted by output mutation: %q", got2)
			}
		})
	}
}

func TestStoreConcurrentAccess(t *testing.T) {
	for _, impl := range allStores() {
		t.Run(impl.name, func(t *testing.T) {
			s := impl.new()
			const workers = 16
			const ops = 300

			var wg sync.WaitGroup
			wg.Add(workers)
			for w := range workers {
				go func(id int) {
					defer wg.Done()
					for i := range ops {
						k := fmt.Sprintf("key:%06d", (id*37+i)%256)
						val := []byte(fmt.Sprintf("v-%d-%d", id, i))
						s.Set(k, val)
						val[0] = '!'
						if got, ok := s.Get(k); ok && len(got) > 0 {
							got[0] = 'Z' // Ensure concurrent output mutation does not race.
						}
						_ = s.Exists([]string{k, "key:000000", "key:000099"})
						if i%5 == 0 {
							_ = s.Del([]string{k, "key:000001"})
						}
					}
				}(w)
			}
			wg.Wait()
		})
	}
}

func TestShardedStoreDistribution(t *testing.T) {
	s := NewShardedStore()
	const totalKeys = 10000
	for i := 0; i < totalKeys; i++ {
		s.Set(fmt.Sprintf("key:%012d", i), []byte("v"))
	}

	nonEmpty := 0
	minCount, maxCount := totalKeys, 0
	for i := range s.shards {
		n := len(s.shards[i].entry)
		if n > 0 {
			nonEmpty++
		}
		if n < minCount {
			minCount = n
		}
		if n > maxCount {
			maxCount = n
		}
	}

	if nonEmpty != shardNum {
		t.Fatalf("non-empty shards = %d, want %d", nonEmpty, shardNum)
	}
	// Ideal average is ~156 keys/shard; reject heavily skewed hashing.
	if minCount < 80 || maxCount > 260 {
		t.Fatalf("skewed shard distribution: min=%d, max=%d (avg=%.1f)", minCount, maxCount, float64(totalKeys)/float64(shardNum))
	}
}

func TestStoreTTLAndLazyExpiration(t *testing.T) {
	s := NewShardedStore()

	// 1. Missing key semantics.
	if got := s.PTTL("missing"); got != -2 {
		t.Fatalf("PTTL(missing) = %d, want -2", got)
	}
	if s.Expire("missing", 1000) {
		t.Fatalf("Expire(missing) = true, want false")
	}
	if s.Expire("missing", 0) {
		t.Fatalf("Expire(missing, 0) = true, want false")
	}
	if s.Persist("missing") {
		t.Fatalf("Persist(missing) = true, want false")
	}

	// 2. Permanent key semantics.
	s.Set("perm", []byte("v"))
	if got := s.PTTL("perm"); got != -1 {
		t.Fatalf("PTTL(perm) = %d, want -1", got)
	}
	if s.Persist("perm") {
		t.Fatalf("Persist(perm) = true, want false (already has no TTL)")
	}

	// 3. SetWithTTL + overwrite with Set clears TTL.
	s.SetWithTTL("over", []byte("v1"), 5000)
	if pttl := s.PTTL("over"); pttl <= 0 || pttl > 5000 {
		t.Fatalf("PTTL(over) = %d, want in (0, 5000]", pttl)
	}
	s.Set("over", []byte("v2"))
	if pttl := s.PTTL("over"); pttl != -1 {
		t.Fatalf("PTTL(over) after Set overwrite = %d, want -1", pttl)
	}

	// 4. Expire + Persist lifecycle.
	if !s.Expire("perm", 80) {
		t.Fatalf("Expire(perm) = false, want true")
	}
	if pttl := s.PTTL("perm"); pttl <= 0 || pttl > 80 {
		t.Fatalf("PTTL(perm) after Expire = %d, want in (0, 80]", pttl)
	}
	if !s.Persist("perm") {
		t.Fatalf("Persist(perm) = false, want true")
	}
	if s.Persist("perm") {
		t.Fatalf("second Persist(perm) = true, want false")
	}
	if pttl := s.PTTL("perm"); pttl != -1 {
		t.Fatalf("PTTL(perm) after Persist = %d, want -1", pttl)
	}

	// 5. Expire with ttl <= 0 immediately deletes existing key and returns true.
	s.Set("z0", []byte("1"))
	if !s.Expire("z0", 0) {
		t.Fatalf("Expire(z0, 0) = false, want true")
	}
	if _, ok := s.Get("z0"); ok {
		t.Fatalf("Get(z0) after Expire(0) = ok, want false")
	}
	s.Set("zneg", []byte("1"))
	if !s.Expire("zneg", -5000) {
		t.Fatalf("Expire(zneg, -5s) = false, want true")
	}
	if s.PTTL("zneg") != -2 {
		t.Fatalf("PTTL(zneg) after Expire(-5s) != -2")
	}

	// 6. Lazy expiration across every entry point (Get, Exists, Del, PTTL, Expire, Persist).
	keys := []string{"exp_get", "exp_exists", "exp_del", "exp_pttl", "exp_expire", "exp_persist"}
	for _, k := range keys {
		s.SetWithTTL(k, []byte("short"), 35)
	}
	time.Sleep(60 * time.Millisecond)

	if val, ok := s.Get("exp_get"); ok || val != nil {
		t.Fatalf("Get(expired) = (%q, %v), want (nil, false)", val, ok)
	}
	if n := s.Exists([]string{"exp_exists", "perm"}); n != 1 {
		t.Fatalf("Exists(expired, perm) = %d, want 1", n)
	}
	if n := s.Del([]string{"exp_del"}); n != 0 {
		t.Fatalf("Del(expired) = %d, want 0", n)
	}
	if pttl := s.PTTL("exp_pttl"); pttl != -2 {
		t.Fatalf("PTTL(expired) = %d, want -2", pttl)
	}
	if s.Expire("exp_expire", 1000) {
		t.Fatalf("Expire(expired) = true, want false")
	}
	if s.Persist("exp_persist") {
		t.Fatalf("Persist(expired) = true, want false")
	}

	// Confirm lazy deletion actually removed the expired entries from shard maps.
	for _, k := range keys {
		sh := &s.shards[hashStringToShard(k)]
		sh.mu.RLock()
		_, stillPresent := sh.entry[k]
		sh.mu.RUnlock()
		if stillPresent {
			t.Fatalf("expired key %q was not lazily deleted from shard map", k)
		}
	}
}

func TestStoreTTLConcurrentAccess(t *testing.T) {
	s := NewShardedStore()
	const workers = 16
	const ops = 400

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range ops {
				k := fmt.Sprintf("hot:%d", (id*7+i)%16)
				val := []byte(fmt.Sprintf("v-%d-%d", id, i))
				switch i % 8 {
				case 0:
					s.Set(k, val)
				case 1:
					s.SetWithTTL(k, val, int64((i%5)+1))
				case 2:
					if got, ok := s.Get(k); ok && len(got) > 0 {
						got[0] = 'X'
					}
				case 3:
					_ = s.Exists([]string{k, "hot:0"})
				case 4:
					if pttl := s.PTTL(k); pttl < -2 {
						t.Errorf("PTTL(%q) returned invalid negative value %d", k, pttl)
						return
					}
				case 5:
					_ = s.Expire(k, int64((i%4)-1))
				case 6:
					_ = s.Persist(k)
				case 7:
					_ = s.Del([]string{k})
				}
			}
		}(w)
	}
	wg.Wait()
}

func TestStoreActiveExpireAndZeroLeak(t *testing.T) {
	// Let any prior test goroutines settle before recording baseline.
	runtime.GC()
	time.Sleep(10 * time.Millisecond)
	baseG := runtime.NumGoroutine()

	s := NewShardedStore()
	// Calling StartActiveExpire twice must only launch one background goroutine.
	s.StartActiveExpire(10 * time.Millisecond)
	s.StartActiveExpire(10 * time.Millisecond)

	// Populate 3000 short-TTL keys across all 64 shards (including shard 63 with >16 rounds)
	// plus permanent, overwritten, and persisted keys.
	const expiringCount = 3000
	for i := 0; i < expiringCount; i++ {
		s.SetWithTTL(fmt.Sprintf("exp:%d", i), []byte("v"), 25)
	}
	for i := 0; i < 20; i++ {
		s.Set(fmt.Sprintf("perm:%d", i), []byte("keep"))
		kOver := fmt.Sprintf("over:%d", i)
		s.SetWithTTL(kOver, []byte("tmp"), 25)
		s.Set(kOver, []byte("keep"))
		kPers := fmt.Sprintf("pers:%d", i)
		s.SetWithTTL(kPers, []byte("tmp"), 25)
		s.Persist(kPers)
	}

	// Never call Get/Exists on expiring keys; wait for background active expiration to clean them.
	deadline := time.Now().Add(2 * time.Second)
	for {
		totalEntries := 0
		totalExpires := 0
		for i := range s.shards {
			s.shards[i].mu.RLock()
			totalEntries += len(s.shards[i].entry)
			totalExpires += len(s.shards[i].expires)
			s.shards[i].mu.RUnlock()
		}
		if totalEntries == 60 && totalExpires == 0 {
			break
		}
		if time.Now().After(deadline) {
			s.Close()
			t.Fatalf("active expire did not clean up in time: entries=%d (want 60), expires=%d (want 0)", totalEntries, totalExpires)
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Verify surviving permanent/overwritten/persisted keys are intact.
	for i := 0; i < 20; i++ {
		for _, prefix := range []string{"perm:", "over:", "pers:"} {
			if val, ok := s.Get(fmt.Sprintf("%s%d", prefix, i)); !ok || string(val) != "keep" && string(val) != "tmp" {
				s.Close()
				t.Fatalf("surviving key %s%d lost or corrupted: (%q, %v)", prefix, i, val, ok)
			}
		}
	}

	// Close must be idempotent and leave zero leaked goroutines.
	s.Close()
	s.Close()

	// Also verify Close on an unstarted store is safe.
	unstarted := NewShardedStore()
	unstarted.Close()

	time.Sleep(20 * time.Millisecond)
	afterG := runtime.NumGoroutine()
	if afterG > baseG {
		t.Fatalf("goroutine leak detected: before=%d, after=%d", baseG, afterG)
	}
}

func TestStoreActiveExpireConcurrentStress(t *testing.T) {
	s := NewShardedStore()
	s.StartActiveExpire(2 * time.Millisecond)
	defer s.Close()

	// Seed shard 63 heavily so activeExpireLoop exercises >16 rounds on the last shard (wraparound check).
	seededShard63 := 0
	for i := 0; seededShard63 < 400; i++ {
		k := fmt.Sprintf("s63:%d", i)
		if hashStringToShard(k) == shardNum-1 {
			s.SetWithTTL(k, []byte("x"), 5)
			seededShard63++
		}
	}

	const workers = 12
	const ops = 300
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range ops {
				k := fmt.Sprintf("mix:%d", (id*13+i)%64)
				switch i % 6 {
				case 0:
					s.SetWithTTL(k, []byte("v"), int64((i%4)+1))
				case 1:
					s.Set(k, []byte("p"))
				case 2:
					_ = s.Del([]string{k})
				case 3:
					_, _ = s.Get(k)
				case 4:
					_ = s.Expire(k, 2)
				case 5:
					_ = s.Persist(k)
				}
			}
		}(w)
	}
	wg.Wait()
	// Give the active loop a couple ticks to finish sweeping shard 63.
	time.Sleep(40 * time.Millisecond)
}

func keysInShard(targetShard, count int) []string {
	keys := make([]string, 0, count)
	for i := 0; len(keys) < count; i++ {
		k := fmt.Sprintf("sh%d:k%d", targetShard, i)
		if hashStringToShard(k) == targetShard {
			keys = append(keys, k)
		}
	}
	return keys
}

func payloadForTotalSize(key string, total int) []byte {
	n := total - len(key)
	if n < 0 {
		n = 0
	}
	return bytes.Repeat([]byte("v"), n)
}

func runWithTimeout(t *testing.T, d time.Duration, desc string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("timeout after %v (%s): likely infinite loop in eviction", d, desc)
	}
}

func TestStoreEvictionCapacityAndAccounting(t *testing.T) {
	t.Run("shard_budget_divides_total_max_bytes", func(t *testing.T) {
		const perShard int64 = 100
		s := NewShardedStoreWithMaxMemory(perShard * int64(shardNum))
		if s.shardMaxBytes != perShard {
			t.Fatalf("shardMaxBytes = %d, want %d (maxBytes / shardNum)", s.shardMaxBytes, perShard)
		}
		if got := NewShardedStoreWithMaxMemory(0).shardMaxBytes; got != 0 {
			t.Fatalf("maxBytes=0 => shardMaxBytes = %d, want 0 (unlimited)", got)
		}
		if got := NewShardedStoreWithMaxMemory(-100).shardMaxBytes; got != 0 {
			t.Fatalf("maxBytes=-100 => shardMaxBytes = %d, want 0 (unlimited)", got)
		}
		if got := NewShardedStoreWithMaxMemory(10).shardMaxBytes; got < 1 {
			t.Fatalf("small positive maxBytes=10 => shardMaxBytes = %d, want >= 1", got)
		}
	})

	t.Run("small_shard_fewer_than_sample_size_no_hang", func(t *testing.T) {
		const perShard int64 = 60
		s := NewShardedStoreWithMaxMemory(perShard * int64(shardNum))
		keys := keysInShard(0, 4)

		runWithTimeout(t, time.Second, "evict when len(sh.entry) < 5", func() {
			for _, k := range keys {
				s.Set(k, payloadForTotalSize(k, 20))
			}
		})

		sh := &s.shards[0]
		sh.mu.RLock()
		used := sh.usedBytes
		cnt := len(sh.entry)
		sh.mu.RUnlock()

		if used > perShard {
			t.Fatalf("shard usedBytes = %d, exceeds shardMaxBytes %d", used, perShard)
		}
		if cnt != 3 {
			t.Fatalf("shard entry count = %d, want 3", cnt)
		}
		if _, ok := s.Get(keys[3]); !ok {
			t.Fatalf("newly inserted key %q should exist", keys[3])
		}
	})

	t.Run("used_bytes_exact_accounting_across_ops", func(t *testing.T) {
		s := NewShardedStoreWithMaxMemory(1000 * int64(shardNum))
		keys := keysInShard(0, 3)
		k0, k1, k2 := keys[0], keys[1], keys[2]

		checkUsed := func(want int64, step string) {
			t.Helper()
			sh := &s.shards[0]
			sh.mu.RLock()
			got := sh.usedBytes
			sh.mu.RUnlock()
			if got != want {
				t.Fatalf("%s: usedBytes = %d, want %d", step, got, want)
			}
		}

		s.Set(k0, payloadForTotalSize(k0, 25))
		checkUsed(25, "after Set")

		s.Set(k0, payloadForTotalSize(k0, 50))
		checkUsed(50, "after overwrite Set")

		s.SetWithTTL(k0, payloadForTotalSize(k0, 30), 15)
		checkUsed(30, "after overwrite SetWithTTL")

		time.Sleep(25 * time.Millisecond)
		if _, ok := s.Get(k0); ok {
			t.Fatalf("expected %q to expire", k0)
		}
		checkUsed(0, "after lazy expiration in Get")

		s.Set(k1, payloadForTotalSize(k1, 40))
		checkUsed(40, "after Set k1")
		if del := s.Del([]string{k1, k1}); del != 1 {
			t.Fatalf("Del(k1) = %d, want 1", del)
		}
		checkUsed(0, "after Del k1")

		s.SetWithTTL(k2, payloadForTotalSize(k2, 35), 60_000)
		checkUsed(35, "after SetWithTTL k2")
		if !s.Expire(k2, 0) {
			t.Fatalf("Expire(k2, 0) = false, want true")
		}
		checkUsed(0, "after Expire(k2, 0)")
	})

	t.Run("single_oversized_entry_does_not_hang", func(t *testing.T) {
		const perShard int64 = 50
		s := NewShardedStoreWithMaxMemory(perShard * int64(shardNum))
		keys := keysInShard(0, 4)

		s.Set(keys[0], payloadForTotalSize(keys[0], 15))
		s.Set(keys[1], payloadForTotalSize(keys[1], 15))
		s.Set(keys[2], payloadForTotalSize(keys[2], 15))

		huge := payloadForTotalSize(keys[3], 200)
		runWithTimeout(t, time.Second, "oversized single entry", func() {
			s.Set(keys[3], huge)
		})

		got, ok := s.Get(keys[3])
		if !ok || !bytes.Equal(got, huge) {
			t.Fatalf("oversized key missing or corrupted")
		}
		sh := &s.shards[0]
		sh.mu.RLock()
		cnt := len(sh.entry)
		used := sh.usedBytes
		sh.mu.RUnlock()
		if cnt != 1 || used != 200 {
			t.Fatalf("after oversized insert: len=%d usedBytes=%d, want len=1 usedBytes=200", cnt, used)
		}
	})

	t.Run("expired_keys_evicted_before_live_keys", func(t *testing.T) {
		const perShard int64 = 60
		keys := keysInShard(0, 4)
		// Repeat to cover randomized Go map iteration orders (e.g. visiting live key before expired key).
		for trial := 0; trial < 15; trial++ {
			s := NewShardedStoreWithMaxMemory(perShard * int64(shardNum))
			s.SetWithTTL(keys[0], payloadForTotalSize(keys[0], 20), 5)
			s.SetWithTTL(keys[1], payloadForTotalSize(keys[1], 20), 5)
			s.Set(keys[2], payloadForTotalSize(keys[2], 20))
			time.Sleep(12 * time.Millisecond)

			runWithTimeout(t, time.Second, "evict expired before live", func() {
				s.Set(keys[3], payloadForTotalSize(keys[3], 20))
			})

			if _, ok := s.Get(keys[2]); !ok {
				t.Fatalf("trial %d: live key %q was wrongly evicted even though expired keys freed enough space", trial, keys[2])
			}
			if _, ok := s.Get(keys[3]); !ok {
				t.Fatalf("trial %d: newly inserted key %q missing", trial, keys[3])
			}
		}
	})
}

func TestStoreEvictionApproximatedLRUPreservesHotKeys(t *testing.T) {
	t.Run("exact_lru_when_entries_at_most_sample_size", func(t *testing.T) {
		const perShard int64 = 100
		keys := keysInShard(0, 5)

		// With 4 entries (<= sample size 5), every entry is sampled so the oldest lastAccess must be evicted.
		// Repeat 8 times so broken random eviction has (1/4)^8 < 0.002% chance of passing.
		for trial := 0; trial < 8; trial++ {
			s := NewShardedStoreWithMaxMemory(perShard * int64(shardNum))
			for i := 0; i < 4; i++ {
				s.Set(keys[i], payloadForTotalSize(keys[i], 25))
				time.Sleep(2 * time.Millisecond)
			}
			// Touch keys[0] via Get so keys[1] becomes strictly the least-recently-used key.
			if _, ok := s.Get(keys[0]); !ok {
				t.Fatalf("trial %d: expected keys[0] to exist", trial)
			}
			time.Sleep(2 * time.Millisecond)

			runWithTimeout(t, time.Second, "evict oldest key in 4-key shard", func() {
				s.Set(keys[4], payloadForTotalSize(keys[4], 25))
			})

			if _, ok := s.Get(keys[1]); ok {
				t.Fatalf("trial %d: expected oldest key %q to be evicted", trial, keys[1])
			}
			for _, survive := range []string{keys[0], keys[2], keys[3], keys[4]} {
				if _, ok := s.Get(survive); !ok {
					t.Fatalf("trial %d: expected newer/hot key %q to survive eviction", trial, survive)
				}
			}
		}
	})

	t.Run("hot_keys_survive_under_sampling_pressure", func(t *testing.T) {
		const entryBytes = 40
		const perShard int64 = 30 * entryBytes // capacity for 30 keys in shard 0
		s := NewShardedStoreWithMaxMemory(perShard * int64(shardNum))
		keys := keysInShard(0, 120)
		hotKeys := keys[:6]
		coldKeys := keys[6:]

		for _, k := range hotKeys {
			s.Set(k, payloadForTotalSize(k, entryBytes))
		}
		time.Sleep(2 * time.Millisecond)

		for i, k := range coldKeys {
			s.Set(k, payloadForTotalSize(k, entryBytes))
			// Refresh hot keys after cold writes so hot keys stay strictly newest.
			if i%2 == 0 {
				time.Sleep(time.Millisecond)
				for _, hk := range hotKeys {
					_, _ = s.Get(hk)
				}
			}
		}

		survived := 0
		for _, hk := range hotKeys {
			if _, ok := s.Get(hk); ok {
				survived++
			}
		}
		if survived < 5 {
			t.Fatalf("only %d/%d hot keys survived approximated LRU eviction, want >= 5", survived, len(hotKeys))
		}
		sh := &s.shards[0]
		sh.mu.RLock()
		used := sh.usedBytes
		sh.mu.RUnlock()
		if used > perShard {
			t.Fatalf("shard usedBytes = %d, exceeds shardMaxBytes %d", used, perShard)
		}
	})

	t.Run("ttl_hot_key_also_refreshes_lru", func(t *testing.T) {
		const perShard int64 = 100
		keys := keysInShard(0, 5)

		for trial := 0; trial < 8; trial++ {
			s := NewShardedStoreWithMaxMemory(perShard * int64(shardNum))
			// keys[0] has a long TTL (not expired), keys[1..3] are permanent.
			s.SetWithTTL(keys[0], payloadForTotalSize(keys[0], 25), 60_000)
			time.Sleep(2 * time.Millisecond)
			for i := 1; i < 4; i++ {
				s.Set(keys[i], payloadForTotalSize(keys[i], 25))
				time.Sleep(2 * time.Millisecond)
			}
			// Reading the live TTL key must refresh its lastAccess so keys[1] is evicted instead.
			if _, ok := s.Get(keys[0]); !ok {
				t.Fatalf("trial %d: expected live TTL key %q to exist", trial, keys[0])
			}
			time.Sleep(2 * time.Millisecond)

			runWithTimeout(t, time.Second, "evict oldest key when hot key has TTL", func() {
				s.Set(keys[4], payloadForTotalSize(keys[4], 25))
			})

			if _, ok := s.Get(keys[1]); ok {
				t.Fatalf("trial %d: expected oldest key %q to be evicted", trial, keys[1])
			}
			if _, ok := s.Get(keys[0]); !ok {
				t.Fatalf("trial %d: live TTL hot key %q was wrongly evicted (Get did not update lastAccess)", trial, keys[0])
			}
		}
	})
}

func TestStoreEvictionConcurrentStress(t *testing.T) {
	const perShard int64 = 256
	s := NewShardedStoreWithMaxMemory(perShard * int64(shardNum))
	s.StartActiveExpire(2 * time.Millisecond)
	defer s.Close()

	const workers = 12
	const ops = 300
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range ops {
				k := fmt.Sprintf("evict:%d", (id*17+i)%96)
				val := bytes.Repeat([]byte("a"), 16+(i%64))
				switch i % 7 {
				case 0:
					s.Set(k, val)
				case 1:
					s.SetWithTTL(k, val, int64((i%5)+1))
				case 2:
					_, _ = s.Get(k)
				case 3:
					_ = s.Del([]string{k})
				case 4:
					_ = s.Expire(k, 3)
				case 5:
					_ = s.Persist(k)
				case 6:
					_ = s.PTTL(k)
				}
			}
		}(w)
	}

	runWithTimeout(t, 10*time.Second, "concurrent eviction + active expire stress", func() {
		wg.Wait()
	})

	// Verify exact usedBytes and expires invariants on every shard.
	for i := 0; i < shardNum; i++ {
		sh := &s.shards[i]
		sh.mu.Lock()
		var sum int64
		for k, e := range sh.entry {
			sum += entrySize(k, e.data)
		}
		if sh.usedBytes != sum {
			sh.mu.Unlock()
			t.Fatalf("shard %d usedBytes drift: got %d, exact sum %d", i, sh.usedBytes, sum)
		}
		for k := range sh.expires {
			if _, ok := sh.entry[k]; !ok {
				sh.mu.Unlock()
				t.Fatalf("shard %d zombie key %q in expires map without entry", i, k)
			}
		}
		sh.mu.Unlock()
	}
}

func TestStoreLargeTTLNoOverflow(t *testing.T) {
	s := NewShardedStore()

	// 9999999999 seconds in milliseconds (~317 years) overflows time.Duration (ns) but fits int64 ms.
	const bigValidMs int64 = 9_999_999_999 * 1000
	s.Set("k1", []byte("keep"))
	if !s.Expire("k1", bigValidMs) {
		t.Fatalf("Expire(k1, bigValidMs) = false, want true")
	}
	if v, ok := s.Get("k1"); !ok || string(v) != "keep" {
		t.Fatalf("Get(k1) after large Expire = (%q, %v), want (keep, true)", v, ok)
	}
	if pttl := s.PTTL("k1"); pttl <= bigValidMs-10_000 || pttl > bigValidMs {
		t.Fatalf("PTTL(k1) = %d, want close to %d", pttl, bigValidMs)
	}

	// Direct Store call with math.MaxInt64 must saturate cleanly to math.MaxInt64 (never wrap negative).
	s.SetWithTTL("k2", []byte("sat"), math.MaxInt64)
	if v, ok := s.Get("k2"); !ok || string(v) != "sat" {
		t.Fatalf("Get(k2) after MaxInt64 SetWithTTL = (%q, %v), want (sat, true)", v, ok)
	}
	pttlSat := s.PTTL("k2")
	// Saturated expireAt should be math.MaxInt64, so PTTL == math.MaxInt64 - nowMs (> MaxInt64/2).
	if pttlSat <= math.MaxInt64/2 {
		t.Fatalf("PTTL(k2) after saturated MaxInt64 = %d, want > MaxInt64/2 (clamp to math.MaxInt64, not MaxInt64/4)", pttlSat)
	}

	s.Set("k3", []byte("sat2"))
	if !s.Expire("k3", math.MaxInt64) {
		t.Fatalf("Expire(k3, MaxInt64) = false, want true")
	}
	if pttl := s.PTTL("k3"); pttl <= math.MaxInt64/2 {
		t.Fatalf("PTTL(k3) after saturated Expire(MaxInt64) = %d, want > MaxInt64/2", pttl)
	}
}

func TestShardCacheLinePadding(t *testing.T) {
	size := unsafe.Sizeof(shard{})
	if size == 0 || size%64 != 0 {
		t.Fatalf("unsafe.Sizeof(shard{}) = %d, want non-zero multiple of 64 bytes to prevent false sharing", size)
	}
	if off := unsafe.Offsetof(shard{}.mu); off != 0 {
		t.Fatalf("unsafe.Offsetof(shard{}.mu) = %d, want 0", off)
	}
}

func TestStoreSetWithOptionNXAndXX(t *testing.T) {
	t.Run("nx_xx_on_missing_live_and_expired", func(t *testing.T) {
		s := NewShardedStore()

		// XX on missing -> false.
		if ok := s.SetWithOption("k", []byte("v1"), SetOption{ExistStatus: XX}); ok {
			t.Fatalf("XX on missing key = true, want false")
		}
		if _, exists := s.Get("k"); exists {
			t.Fatalf("key should not exist after failed XX")
		}

		// NX on missing -> true.
		if ok := s.SetWithOption("k", []byte("v1"), SetOption{ExistStatus: NX}); !ok {
			t.Fatalf("NX on missing key = false, want true")
		}
		// NX on live -> false, preserves old value.
		if ok := s.SetWithOption("k", []byte("v2"), SetOption{ExistStatus: NX}); ok {
			t.Fatalf("NX on live key = true, want false")
		}
		if v, exists := s.Get("k"); !exists || string(v) != "v1" {
			t.Fatalf("Get(k) after failed NX = (%q, %v), want (v1, true)", v, exists)
		}

		// XX on live with short PX -> true.
		if ok := s.SetWithOption("k", []byte("v2"), SetOption{ExistStatus: XX, ExpireStatus: PX, ExpireTime: 30}); !ok {
			t.Fatalf("XX on live key = false, want true")
		}
		if v, exists := s.Get("k"); !exists || string(v) != "v2" {
			t.Fatalf("Get(k) after XX = (%q, %v), want (v2, true)", v, exists)
		}

		time.Sleep(50 * time.Millisecond)

		// XX on expired key -> false, and must clean up stale entry.
		if ok := s.SetWithOption("k", []byte("v3"), SetOption{ExistStatus: XX}); ok {
			t.Fatalf("XX on expired key = true, want false")
		}
		sh := &s.shards[hashStringToShard("k")]
		sh.mu.RLock()
		_, stillInEntry := sh.entry["k"]
		_, stillInExpires := sh.expires["k"]
		usedAfterXX := sh.usedBytes
		sh.mu.RUnlock()
		if stillInEntry || stillInExpires || usedAfterXX != 0 {
			t.Fatalf("expired key not cleaned on failed XX: entry=%v expires=%v usedBytes=%d", stillInEntry, stillInExpires, usedAfterXX)
		}

		// NX on expired key -> true.
		s.SetWithTTL("k2", []byte("old"), 25)
		time.Sleep(45 * time.Millisecond)
		if ok := s.SetWithOption("k2", []byte("new"), SetOption{ExistStatus: NX}); !ok {
			t.Fatalf("NX on expired key = false, want true")
		}
		if v, exists := s.Get("k2"); !exists || string(v) != "new" {
			t.Fatalf("Get(k2) after NX on expired = (%q, %v), want (new, true)", v, exists)
		}
	})

	t.Run("pxat_future_and_past_semantics", func(t *testing.T) {
		s := NewShardedStore()
		future := time.Now().UnixMilli() + 60_000
		if ok := s.SetWithOption("p", []byte("alive"), SetOption{ExpireStatus: PXAT, ExpireTime: future}); !ok {
			t.Fatalf("PXAT future = false, want true")
		}
		if pttl := s.PTTL("p"); pttl <= 50_000 || pttl > 60_000 {
			t.Fatalf("PTTL(p) = %d, want (50000, 60000]", pttl)
		}

		// NX + past PXAT on existing key must fail AND preserve existing key.
		if ok := s.SetWithOption("p", []byte("dead"), SetOption{ExistStatus: NX, ExpireStatus: PXAT, ExpireTime: 1000}); ok {
			t.Fatalf("NX + past PXAT on live key = true, want false")
		}
		if v, exists := s.Get("p"); !exists || string(v) != "alive" {
			t.Fatalf("live key corrupted by failed NX+past PXAT: (%q, %v)", v, exists)
		}

		// Unconditional past PXAT on existing key must return true AND delete existing key.
		if ok := s.SetWithOption("p", []byte("dead"), SetOption{ExpireStatus: PXAT, ExpireTime: 1000}); !ok {
			t.Fatalf("past PXAT on live key = false, want true")
		}
		if v, exists := s.Get("p"); exists {
			t.Fatalf("key still exists after past PXAT overwrite: (%q, %v), want deleted", v, exists)
		}

		// Past PXAT on full shard must NOT evict live keys.
		const entryBytes = 40
		const perShard int64 = 3 * entryBytes
		bounded := NewShardedStoreWithMaxMemory(perShard * int64(shardNum))
		keys := keysInShard(0, 4)
		for _, k := range keys[:3] {
			bounded.Set(k, payloadForTotalSize(k, entryBytes))
		}
		if ok := bounded.SetWithOption(keys[3], payloadForTotalSize(keys[3], entryBytes), SetOption{ExpireStatus: PXAT, ExpireTime: 1000}); !ok {
			t.Fatalf("past PXAT on bounded store = false, want true")
		}
		for _, k := range keys[:3] {
			if _, exists := bounded.Get(k); !exists {
				t.Fatalf("live key %q was unexpectedly evicted by past PXAT write", k)
			}
		}
	})
}

func TestStoreSetWithOptionConcurrentNXLock(t *testing.T) {
	s := NewShardedStore()
	const workers = 50
	const rounds = 100

	for round := range rounds {
		lockKey := fmt.Sprintf("dist-lock-%d", round)
		var winners atomic.Int64
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers)

		for w := range workers {
			go func(id int) {
				defer wg.Done()
				<-start
				ok := s.SetWithOption(lockKey, []byte(fmt.Sprintf("owner-%d", id)), SetOption{
					ExistStatus:  NX,
					ExpireStatus: PX,
					ExpireTime:   5000,
				})
				if ok {
					winners.Add(1)
				}
			}(w)
		}

		close(start)
		wg.Wait()

		if got := winners.Load(); got != 1 {
			t.Fatalf("round %d: %d goroutines acquired NX lock simultaneously, want exactly 1", round, got)
		}
	}
}

func BenchmarkStoreParallelSet(b *testing.B) {
	keys := make([]string, 10000)
	for i := range keys {
		keys[i] = fmt.Sprintf("key:%012d", i)
	}
	val := bytes.Repeat([]byte("a"), 64)

	for _, impl := range allStores() {
		b.Run(impl.name, func(b *testing.B) {
			s := impl.new()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					s.Set(keys[i%len(keys)], val)
					i++
				}
			})
		})
	}
}

func BenchmarkStoreParallelGet(b *testing.B) {
	keys := make([]string, 10000)
	val := bytes.Repeat([]byte("a"), 64)
	for i := range keys {
		keys[i] = fmt.Sprintf("key:%012d", i)
	}

	for _, impl := range allStores() {
		b.Run(impl.name, func(b *testing.B) {
			s := impl.new()
			for _, k := range keys {
				s.Set(k, val)
			}
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					_, _ = s.Get(keys[i%len(keys)])
					i++
				}
			})
		})
	}
}
