# ShardKV

[![CI](https://github.com/lightoneko/ShardKV/actions/workflows/ci.yml/badge.svg)](https://github.com/lightoneko/ShardKV/actions/workflows/ci.yml)

用 Go 实现的**单机**、Redis 协议兼容（RESP2）高并发内存 KV 存储，支持 `redis-cli` / `redis-benchmark` 直连。

## 核心特性

- **协议兼容与抗 DoS**：完整支持 5 种 RESP2 类型与 Pipeline 批量请求，通过 **127 项真实 Redis 7 差分测试（0 diffs）**；服务端热路径采用扁平化 `ReadCommand` 与防预分配/递归深度/总字节限流，杜绝 `*N`/`$N` 假头放大 OOM。
- **并发与稳定性**：64 分片 `sync.RWMutex`（每分片 64 字节对齐防伪共享）、连接空闲超时与优雅关闭，全路径通过 Go `-race` 竞态与零协程泄漏检测。
- **TTL 过期**：毫秒级 `int64` 过期时间戳（含乘法/加法溢出防护），支持惰性过期 + 后台定期采样清理。
- **内存淘汰**：支持配置内存上限并按近似 LRU 策略自动淘汰冷数据。

## 性能表现

> 环境：WSL2 Ubuntu（i9-13900HX / 15Gi / Go 1.27.4），`redis-benchmark -c 50 -r 10000 -d 64`。完整口径与优化演进见 [BENCHMARK.md](./BENCHMARK.md)。

| 场景 | 命令 | QPS | P50 延迟 | 相对真 Redis 7 |
| --- | --- | ---: | ---: | ---: |
| Pipeline (`-P 16`) | `SET` | **172.1w** | `0.207ms` | **97.1%** |
| Pipeline (`-P 16`) | `GET` | **193.4w** | `0.175ms` | **87.2%** |
| 逐条请求 | `SET` / `GET` | **16.3w / 17.0w** | `0.111ms` | P50 持平 |

> 编码微基准 **`0 B/op, 0 allocs/op`** · 扁平化命令解析 **`148.5 ns/op, 109 B/op`** · 用户态锁争抢 **`1.26%`**

## 架构与目录

```text
Client ──▶ internal/server ──▶ internal/resp ──▶ internal/command ──▶ internal/store
```

```text
.
├── cmd/server/          # 服务入口、环境变量配置与优雅停机编排
├── internal/
│   ├── resp/            # RESP2 流式编解码
│   ├── server/          # TCP Server、Pipeline、超时与差分测试
│   ├── command/         # 命令路由与参数校验
│   └── store/           # 分片存储、TTL 过期与近似 LRU 淘汰
├── BENCHMARK.md         # v0 → v1 性能演进与压测报告
├── DIFF_REPORT.md       # 真实 Redis 7 协议差分报告（127 项 0 diffs）
└── Makefile
```

## 支持命令

| 分类 | 命令 |
| --- | --- |
| **基础连通** | `PING [message]` · `ECHO message` |
| **键值操作** | `SET key value [NX \| XX] [EX sec \| PX ms \| PXAT unix-ms]` · `GET key` · `DEL key [key ...]` · `EXISTS key [key ...]` |
| **过期管理** | `EXPIRE key sec` · `PEXPIRE key ms` · `TTL key` · `PTTL key` · `PERSIST key` |
| **客户端兼容** | `COMMAND` · `CLIENT` · `CONFIG` |

## 快速开始

```bash
go build -o bin/shardkv ./cmd/server
./bin/shardkv                          # 默认监听 :6380
redis-cli -p 6380                      # 另一终端连接
```

### 运行配置

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `MAX_MEMORY_BYTES` | 不限 | 环境变量，总内存上限（字节，仅统计 `key+value` 有效载荷字节数，不含 Go map/结构体元数据开销），启用近似 LRU 淘汰 |
| `PPROF_ADDR` | 关闭 | 环境变量，非空时开启 `pprof` 与 mutex 采样（如 `:6060`） |
| 监听端口 / 空闲超时 | `:6380` / `5m` | 内置默认配置 |

## 测试与报告

```bash
make check                                                                                     # go vet + go test -race
REAL_REDIS_ADDR=127.0.0.1:6379 go test -race -v -run TestDiffAgainstRealRedis ./internal/server
go test -bench=. -benchmem ./internal/resp                                                     # RESP 编码微基准
```

- [性能演进与压测报告（BENCHMARK.md）](./BENCHMARK.md)
- [真实 Redis 7 差分测试报告（DIFF_REPORT.md）](./DIFF_REPORT.md)
