package store

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"time"
)

const shardNum int = 64

/*
Function List

NewShardedStore
Set
Get
Del
Exists
SetWithTTL
Expire
PTTL
Persist
StartActiveExpire
activeExpireLoop
Close
hashStringToShard
isExpire
deleteLocked
---------------

*/

type entry struct {
	data       []byte
	ExpireAt   int64
	lastAccess atomic.Int64
}

type shard struct {
	mu        sync.RWMutex
	entry     map[string]*entry
	expires   map[string]struct{}
	usedBytes int64
	_         [16]byte
}

type ShardedStore struct {
	shards        []shard
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	startOnce     sync.Once
	closeOnce     sync.Once
	shardMaxBytes int64
}

func NewShardedStore() *ShardedStore {

	sds := ShardedStore{
		shards: make([]shard, shardNum),
	}

	ctx, cancel := context.WithCancel(context.Background())

	sds.ctx = ctx
	sds.cancel = cancel

	for i := 0; i < shardNum; i++ {
		sds.shards[i].entry = make(map[string]*entry)
		sds.shards[i].expires = make(map[string]struct{})
	}
	return &sds
}

func NewShardedStoreWithMaxMemory(maxBytes int64) *ShardedStore {

	sds := NewShardedStore()

	sds.shardMaxBytes = maxBytes / int64(shardNum)

	if sds.shardMaxBytes <= 0 {
		sds.shardMaxBytes = 0
	}

	if maxBytes > 0 && sds.shardMaxBytes == 0 {
		sds.shardMaxBytes = 1
	}

	return sds
}

func (s *ShardedStore) SetWithOption(key string, value []byte, opt SetOption) bool {
	whichShard := hashStringToShard(key)

	s.shards[whichShard].mu.Lock()
	defer s.shards[whichShard].mu.Unlock()

	switch opt.ExistStatus {
	case NX:
		if s.isExistLocked(&s.shards[whichShard], key) {
			return false
		}
	case XX:
		if !s.isExistLocked(&s.shards[whichShard], key) {
			return false
		}
	}

	switch opt.ExpireStatus {
	case NoExpireTime:
		{
			toStore := bytes.Clone(value)

			deleteLocked(&s.shards[whichShard], key)

			newBytes := entrySize(key, toStore)

			if s.shardMaxBytes > 0 {
				s.evictLocked(&s.shards[whichShard], newBytes)
			}

			s.shards[whichShard].usedBytes += newBytes

			e := &entry{data: toStore, ExpireAt: InfinityTTL}

			e.lastAccess.Store(time.Now().UnixNano())

			s.shards[whichShard].entry[key] = e
		}
	case EX:
		{
			toStore := bytes.Clone(value)

			//把负数时间处理留在router里

			deleteLocked(&s.shards[whichShard], key)

			newBytes := entrySize(key, toStore)

			if s.shardMaxBytes > 0 {
				s.evictLocked(&s.shards[whichShard], newBytes)
			}

			nowMs := time.Now().UnixMilli()

			var ExpireMs int64

			if opt.ExpireTime > MaxInt64-nowMs {
				ExpireMs = MaxInt64
			} else {
				ExpireMs = opt.ExpireTime + nowMs
			}

			e := &entry{data: toStore, ExpireAt: ExpireMs}

			e.lastAccess.Store(time.Now().UnixNano())

			s.shards[whichShard].usedBytes += newBytes

			s.shards[whichShard].entry[key] = e

			s.shards[whichShard].expires[key] = struct{}{}
		}
	case PX:
		{
			toStore := bytes.Clone(value)

			//把负数时间处理留在router里

			deleteLocked(&s.shards[whichShard], key)

			newBytes := entrySize(key, toStore)

			if s.shardMaxBytes > 0 {
				s.evictLocked(&s.shards[whichShard], newBytes)
			}

			nowMs := time.Now().UnixMilli()

			var ExpireMs int64

			if opt.ExpireTime > MaxInt64-nowMs {
				ExpireMs = MaxInt64
			} else {
				ExpireMs = opt.ExpireTime + nowMs
			}

			e := &entry{data: toStore, ExpireAt: ExpireMs}

			e.lastAccess.Store(time.Now().UnixNano())

			s.shards[whichShard].usedBytes += newBytes

			s.shards[whichShard].entry[key] = e

			s.shards[whichShard].expires[key] = struct{}{}
		}
	case PXAT:
		{
			nowMs := time.Now().UnixMilli()

			if nowMs >= opt.ExpireTime {
				deleteLocked(&s.shards[whichShard], key)
				return true
			}

			toStore := bytes.Clone(value)

			deleteLocked(&s.shards[whichShard], key)

			newBytes := entrySize(key, toStore)

			if s.shardMaxBytes > 0 {
				s.evictLocked(&s.shards[whichShard], newBytes)
			}

			e := &entry{data: toStore, ExpireAt: opt.ExpireTime}

			e.lastAccess.Store(time.Now().UnixNano())

			s.shards[whichShard].usedBytes += newBytes

			s.shards[whichShard].entry[key] = e

			s.shards[whichShard].expires[key] = struct{}{}
		}
	}
	return true
}

func (s *ShardedStore) isExistLocked(sh *shard, key string) bool {
	value, ok := sh.entry[key]

	if !ok {
		return false
	}

	if value.ExpireAt == InfinityTTL {
		return true
	}

	if s.isExpire(value.ExpireAt, time.Now().UnixMilli()) {
		deleteLocked(sh, key)
		return false
	}

	return true
}

func (s *ShardedStore) Set(key string, value []byte) {
	whichShard := hashStringToShard(key)

	s.shards[whichShard].mu.Lock()
	defer s.shards[whichShard].mu.Unlock()

	toStore := bytes.Clone(value)

	deleteLocked(&s.shards[whichShard], key)

	newBytes := entrySize(key, toStore)

	if s.shardMaxBytes > 0 {
		s.evictLocked(&s.shards[whichShard], newBytes)
	}

	s.shards[whichShard].usedBytes += newBytes

	e := &entry{data: toStore, ExpireAt: InfinityTTL}

	e.lastAccess.Store(time.Now().UnixNano())

	s.shards[whichShard].entry[key] = e

}

func (s *ShardedStore) Get(key string) ([]byte, bool) {
	whichShard := hashStringToShard(key)

	var toStore []byte

	_, needExpire, ok := func() (*entry, bool, bool) {
		s.shards[whichShard].mu.RLock()
		defer s.shards[whichShard].mu.RUnlock()

		value, ok := s.shards[whichShard].entry[key]

		if !ok {
			return nil, false, false
		}

		if value.ExpireAt == InfinityTTL {
			toStore = bytes.Clone(value.data)
			value.lastAccess.Store(time.Now().UnixNano())
			return value, false, true
		}

		if s.isExpire(value.ExpireAt, time.Now().UnixMilli()) {
			return value, true, true
		}

		toStore = bytes.Clone(value.data)
		value.lastAccess.Store(time.Now().UnixNano())
		return value, false, true
	}()

	if !ok {
		return nil, false
	}

	if needExpire {
		toStore, ok := func() ([]byte, bool) {
			s.shards[whichShard].mu.Lock()
			defer s.shards[whichShard].mu.Unlock()

			valueLock, ok := s.shards[whichShard].entry[key]
			if !ok {
				return nil, false
			}

			if s.isExpire(valueLock.ExpireAt, time.Now().UnixMilli()) {
				deleteLocked(&s.shards[whichShard], key)

				return nil, false
			}

			toStore := bytes.Clone(valueLock.data)
			valueLock.lastAccess.Store(time.Now().UnixNano())

			return toStore, true
		}()

		return toStore, ok
	}

	return toStore, true
}
func (s *ShardedStore) Del(keys []string) int64 {
	//我想了想，把一个shard里的统一处理应该会好过每个hash锁一次处理一次
	//如果是从这个角度出发 要减少锁的话 我想再加一层缓冲层 让这里面的读完了再一次性加锁处理
	//但是如果直接为了每个Del就创建64个slice， 好像又不是很值得 或许得出现某个shard再创建对应的slice
	// 到时候还是得看哪种方案耗时小

	count := 0

	for i := 0; i < len(keys); i++ {
		whichShard := hashStringToShard(keys[i])
		func(key string) {
			s.shards[whichShard].mu.Lock()
			defer s.shards[whichShard].mu.Unlock()

			value, ok := s.shards[whichShard].entry[key]
			if !ok {
				return
			}
			if s.isExpire(value.ExpireAt, time.Now().UnixMilli()) {
				deleteLocked(&s.shards[whichShard], key)
				return
			}

			deleteLocked(&s.shards[whichShard], key)
			count++
		}(keys[i])
	}

	return int64(count)
}
func (s *ShardedStore) Exists(keys []string) int64 {

	count := 0

	for i := 0; i < len(keys); i++ {
		whichShard := hashStringToShard(keys[i])
		func(key string) {
			_, needExpire, ok := func() (*entry, bool, bool) {
				s.shards[whichShard].mu.RLock()
				defer s.shards[whichShard].mu.RUnlock()

				value, ok := s.shards[whichShard].entry[key]
				if !ok {
					return nil, false, false
				}

				if s.isExpire(value.ExpireAt, time.Now().UnixMilli()) {
					return value, true, true
				}
				return value, false, true
			}()

			if !ok {
				return
			}

			if needExpire {

				func() {
					s.shards[whichShard].mu.Lock()
					defer s.shards[whichShard].mu.Unlock()

					valueLock, ok := s.shards[whichShard].entry[key]
					if !ok {
						return
					}

					if s.isExpire(valueLock.ExpireAt, time.Now().UnixMilli()) {
						deleteLocked(&s.shards[whichShard], key)

						return
					}

					count++
				}()

				return
			}

			count++
		}(keys[i])
	}

	return int64(count)
}

func (s *ShardedStore) SetWithTTL(key string, value []byte, ttlMs int64) {
	whichShard := hashStringToShard(key)

	s.shards[whichShard].mu.Lock()
	defer s.shards[whichShard].mu.Unlock()

	toStore := bytes.Clone(value)

	//把负数时间处理留在router里

	deleteLocked(&s.shards[whichShard], key)

	newBytes := entrySize(key, toStore)

	if s.shardMaxBytes > 0 {
		s.evictLocked(&s.shards[whichShard], newBytes)
	}

	nowMs := time.Now().UnixMilli()

	var ExpireMs int64

	if ttlMs > MaxInt64-nowMs {
		ExpireMs = MaxInt64
	} else {
		ExpireMs = ttlMs + nowMs
	}

	e := &entry{data: toStore, ExpireAt: ExpireMs}

	e.lastAccess.Store(time.Now().UnixNano())

	s.shards[whichShard].usedBytes += newBytes

	s.shards[whichShard].entry[key] = e

	s.shards[whichShard].expires[key] = struct{}{}

}

func (s *ShardedStore) Expire(key string, ttlMs int64) bool {
	whichShard := hashStringToShard(key)

	s.shards[whichShard].mu.Lock()
	defer s.shards[whichShard].mu.Unlock()

	value, ok := s.shards[whichShard].entry[key]
	if !ok {
		return false
	}

	if s.isExpire(value.ExpireAt, time.Now().UnixMilli()) {
		deleteLocked(&s.shards[whichShard], key)

		return false
	}

	if ttlMs <= 0 {
		deleteLocked(&s.shards[whichShard], key)

		return true
	}

	nowMs := time.Now().UnixMilli()

	var ExpireMs int64

	if ttlMs > MaxInt64-nowMs {
		ExpireMs = MaxInt64
	} else {
		ExpireMs = ttlMs + nowMs
	}

	value.ExpireAt = ExpireMs

	s.shards[whichShard].expires[key] = struct{}{}

	return true
}

const ExpireOrNotExist int64 = -2
const InfinityTTL int64 = -1
const ExpireToDelete int64 = -3

func (s *ShardedStore) PTTL(key string) int64 {
	whichShard := hashStringToShard(key)

	pttl := func() int64 {
		s.shards[whichShard].mu.RLock()
		defer s.shards[whichShard].mu.RUnlock()

		value, ok := s.shards[whichShard].entry[key]
		if !ok {
			return ExpireOrNotExist
		}

		if value.ExpireAt == InfinityTTL {
			return InfinityTTL
		}

		nowTime := time.Now().UnixMilli()

		if s.isExpire(value.ExpireAt, nowTime) {
			return ExpireToDelete
		}

		return value.ExpireAt - nowTime
	}()

	if pttl == ExpireToDelete {

		pttlLock := func() int64 {
			s.shards[whichShard].mu.Lock()
			defer s.shards[whichShard].mu.Unlock()

			valueLock, ok := s.shards[whichShard].entry[key]
			if !ok {
				return ExpireOrNotExist
			}

			nowTime := time.Now().UnixMilli()

			if valueLock.ExpireAt == InfinityTTL {
				return InfinityTTL
			}

			if s.isExpire(valueLock.ExpireAt, nowTime) {
				deleteLocked(&s.shards[whichShard], key)

				return ExpireOrNotExist
			}

			return valueLock.ExpireAt - nowTime
		}()

		return pttlLock
	}

	return pttl
}

func (s *ShardedStore) Persist(key string) bool {
	whichShard := hashStringToShard(key)

	s.shards[whichShard].mu.Lock()
	defer s.shards[whichShard].mu.Unlock()

	value, ok := s.shards[whichShard].entry[key]
	if !ok {
		return false
	}

	if s.isExpire(value.ExpireAt, time.Now().UnixMilli()) {
		deleteLocked(&s.shards[whichShard], key)

		return false
	}

	if value.ExpireAt == InfinityTTL {
		return false
	} else {
		value.ExpireAt = InfinityTTL
		delete(s.shards[whichShard].expires, key)

		return true
	}
}

func (s *ShardedStore) StartActiveExpire(interval time.Duration) {
	if interval <= 0 {
		return
	}

	s.startOnce.Do(func() {
		s.wg.Add(1)
		go s.activeExpireLoop(interval)
	})
}

func (s *ShardedStore) activeExpireLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	defer s.wg.Done()

	flag := 1

	curShard := 0

	countAdd := 0

	for {
		select {
		case <-s.ctx.Done():
			{
				flag = 0
			}
		case <-ticker.C:
			{
				var expired [20]string

				loopCount := 0

				limitTimer := time.Now().Add(25 * time.Millisecond)

				countAdd = 0

				for {
					if countAdd >= shardNum {
						break
					}

					expiredNum := 0

					if !limitTimer.After(time.Now()) {
						break
					}

					func() {
						s.shards[curShard].mu.RLock()
						defer s.shards[curShard].mu.RUnlock()

						count := 0
						for item := range s.shards[curShard].expires {
							value, ok := s.shards[curShard].entry[item]
							if ok {
								if s.isExpire(value.ExpireAt, time.Now().UnixMilli()) {
									expired[expiredNum] = item
									expiredNum++
								}
							}

							count++
							if count >= 20 {
								break
							}
						}
					}()

					if expiredNum == 0 {
						loopCount = 0
						curShard = (curShard + 1) % shardNum
						countAdd++
						continue
					}

					func() {
						s.shards[curShard].mu.Lock()
						defer s.shards[curShard].mu.Unlock()

						for j := 0; j < expiredNum; j++ {
							value, ok := s.shards[curShard].entry[expired[j]]
							if ok {
								if s.isExpire(value.ExpireAt, time.Now().UnixMilli()) {
									deleteLocked(&s.shards[curShard], expired[j])
								}
							}
						}
					}()

					if expiredNum > 5 {
						if loopCount >= 16 {
							loopCount = 0
							curShard = (curShard + 1) % shardNum
							countAdd++
							continue
						}

						loopCount++
						continue
					}

					loopCount = 0
					curShard = (curShard + 1) % shardNum
					countAdd++
				}
			}
		}
		if flag == 0 {
			break
		}
	}
}

func (s *ShardedStore) Close() {
	s.closeOnce.Do(func() {
		s.cancel()
		s.wg.Wait()
	})
}

const perRoundSelect int = 5

const MaxInt64 = 1<<63 - 1

func (s *ShardedStore) evictLocked(sh *shard, newSize int64) {
	count := 0

	for sh.usedBytes+newSize > s.shardMaxBytes && len(sh.entry) > 0 {
		count = 0

		var minAccess int64 = MaxInt64

		var toDeleteKey string

		tn := time.Now().UnixMilli()

		for k, e := range sh.entry {
			//diff的时候 我想如果isExpire的话 那判断一下是不是仍然大于最大内存，
			//如果是的话 直接保留刚刚判断的几个toDeleteKey继续用

			if s.isExpire(e.ExpireAt, tn) {
				deleteLocked(sh, k)
				if sh.usedBytes+newSize > s.shardMaxBytes && len(sh.entry) > 0 {
					continue
				}

				break
			}

			ts := e.lastAccess.Load()

			if minAccess > ts {
				minAccess = ts
				toDeleteKey = k
			}

			count++
			if count == perRoundSelect {
				break
			}
		}

		if sh.usedBytes+newSize > s.shardMaxBytes && len(sh.entry) > 0 && count > 0 {
			deleteLocked(sh, toDeleteKey)
		}
	}
}

const hPrime uint32 = uint32(16777619)

func hashStringToShard(key string) (val int) {
	hVal := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		hVal ^= uint32(key[i])
		hVal *= hPrime
	}

	val = int(hVal & (uint32(shardNum) - 1))
	return val
}

func (s *ShardedStore) isExpire(ttl int64, nowTime int64) bool { //ExpireAt , time.Now()
	if ttl <= nowTime {
		if ttl == -1 {
			return false
		}
		return true
	}

	return false
}

func deleteLocked(sh *shard, key string) {
	//mustLockCanUseThisFunction!

	old, ok := sh.entry[key]

	if !ok {
		return
	}

	delete(sh.entry, key)
	delete(sh.expires, key)

	sh.usedBytes -= entrySize(key, old.data)
}

func entrySize(key string, val []byte) int64 {
	return int64(len(key) + len(val))
}
