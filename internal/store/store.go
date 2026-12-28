package store

type Store interface {
	Set(key string, value []byte)
	Get(key string) ([]byte, bool)
	Del(keys []string) int64
	Exists(keys []string) int64
	SetWithTTL(key string, value []byte, ttlMs int64)
	Expire(key string, ttlMs int64) bool
	PTTL(key string) int64
	Persist(key string) bool
}
