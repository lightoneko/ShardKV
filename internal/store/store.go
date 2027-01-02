package store

const NX int = 1
const XX int = 2

const NoExpireTime = 0
const EX int = 1
const PX int = 2
const PXAT int = 3

type SetOption struct {
	ExistStatus  int
	ExpireStatus int
	ExpireTime   int64
}

type Store interface {
	Set(key string, value []byte)
	Get(key string) ([]byte, bool)
	Del(keys []string) int64
	Exists(keys []string) int64
	SetWithTTL(key string, value []byte, ttlMs int64)
	Expire(key string, ttlMs int64) bool
	PTTL(key string) int64
	Persist(key string) bool
	SetWithOption(key string, value []byte, opt SetOption) bool
}
