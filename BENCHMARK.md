# ShardKV 性能演进与压测报告（v0 → v1）

本文整合压测环境、v0 基线瓶颈剖析（`pprof`）以及 v1 两阶段优化（消锁分片 + 逃逸分析零分配）的同口径量化对比。

---

## 1. 测试环境与口径

| 项目 | 配置 |
| --- | --- |
| CPU | 13th Gen Intel(R) Core(TM) i9-13900HX (2.20 GHz) |
| 内存 | 15 GiB |
| 操作系统 | WSL2 Ubuntu |
| Go 版本 | Go 1.27.4 |
| 压测工具 | `redis-benchmark` 7.0.15 |
| 对照基线 | 真实 Redis 7（Docker 容器内原生 loopback） |
| 统一压测参数 | `-c 50 -r 10000 -d 64`（逐条 `-n 100000`；Pipeline `-P 16 -n 1000000`） |

### 复现命令

```bash
# ShardKV (:6380) - 逐条与 Pipeline
redis-benchmark -h 127.0.0.1 -p 6380 -t set,get -n 100000 -c 50 -r 10000 -d 64 --csv
redis-benchmark -h 127.0.0.1 -p 6380 -t set,get -n 1000000 -c 50 -P 16 -r 10000 -d 64 --csv

# 真实 Redis 7 (容器内原生 loopback) - 同口径对照
docker exec todo-redis redis-benchmark -t set,get -n 100000 -c 50 -r 10000 -d 64 --csv
docker exec todo-redis redis-benchmark -t set,get -n 1000000 -c 50 -P 16 -r 10000 -d 64 --csv
```

---

## 2. v0 基线表现与 pprof 瓶颈定位

### v0 基线数据（全局单锁 `sync.RWMutex`）

| 场景 (`-c 50 -r 10000 -d 64`) | 目标 | 命令 | QPS (req/s) | 相对真 Redis 7 | P50 (ms) | P99 (ms) |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 逐条 (`-n 100k`) | ShardKV (`v0`) | `SET` | 151,976 | 72.2% | 0.127 | 3.023 |
| 逐条 (`-n 100k`) | 真 Redis 7 | `SET` | 210,526 | 100.0% | 0.111 | 0.319 |
| 逐条 (`-n 100k`) | ShardKV (`v0`) | `GET` | 155,280 | 67.2% | 0.119 | 3.479 |
| 逐条 (`-n 100k`) | 真 Redis 7 | `GET` | 230,947 | 100.0% | 0.111 | 0.255 |
| Pipeline `-P 16` (`-n 1M`) | ShardKV (`v0`) | `SET` | 1,070,664 | 60.4% | 0.511 | 2.727 |
| Pipeline `-P 16` (`-n 1M`) | 真 Redis 7 | `SET` | 1,773,050 | 100.0% | 0.391 | 0.623 |
| Pipeline `-P 16` (`-n 1M`) | ShardKV (`v0`) | `GET` | 1,628,664 | 73.5% | 0.207 | 4.143 |
| Pipeline `-P 16` (`-n 1M`) | 真 Redis 7 | `GET` | 2,217,295 | 100.0% | 0.303 | 0.559 |

### `pprof` 定位出的两大根因

1. **锁争抢（`pprof mutex` = 25.05%）**：
   - `Store.Set` 全局单一写锁占比高达 **24.87%**，导致 50 并发下 Pipeline `SET` 远落后于 `GET`。
   - `Server.handleConn` 每条命令调用 `isServerClosed()` 抢同一把全局 `s.mu`。
2. **热路径高频小对象堆分配（`alloc_objects` = 6.85 次/命令）**：
   - `WriteValue` 内部 `strconv.FormatInt` + `[]byte(...)` 临时分配；
   - `extractArgs` 每条命令新建切片、`readLine` 使用 `ReadBytes` 拷贝整行；
   - 高频分配触发 GC 标记辅助与抖动，使 P99 尾延迟高出真 Redis 7 约 5～13 倍。

---

## 3. 两阶段优化演进

### 阶段一（v1-step1）：消除全局锁与分片化
- `Server.isClosed` 改用 `atomic.Bool`，彻底移除热路径 `s.mu` 争抢；`SetReadDeadline` 门控仅在 `reader.Buffered() == 0` 时刷新。
- 存储层重构为 **64 分片 `ShardedStore`**（FNV-1a 哈希；初版使用 `[32]byte` 填充实际总长 80B，后续重构为末尾 `[16]byte` 凑整精确 **64 字节** Cache Line 对齐，并以 `unsafe.Sizeof(shard{})%64 == 0` 单测锁定）。
- 常用回复（`OK`/`PONG` 等）复用包级只读 `[]byte`。

| 场景 (`-c 50 -r 10000 -d 64`) | 命令 | `v0` | `v1-step1` | 相对 `v0` 变化 | 相对真 Redis 7 |
| --- | --- | ---: | ---: | --- | --- |
| Pipeline `-P 16` (`1M`) | `SET` | 107.1w · P50 `0.511ms` | 168.4w · P50 `0.215ms` | QPS +57.2%，P50 -57.9% | 94.9% |
| Pipeline `-P 16` (`1M`) | `GET` | 162.9w · P50 `0.207ms` | 196.9w · P50 `0.167ms` | QPS +20.9%，P50 -19.3% | 88.8% |
| 逐条 (`100k`) | `SET` | 15.2w · P50 `0.127ms` | 16.9w · P50 `0.111ms` | QPS +11.1% | P50 追平 |
| 逐条 (`100k`) | `GET` | 15.5w · P50 `0.119ms` | 17.3w · P50 `0.111ms` | QPS +11.6% | P50 追平 |

### 阶段二（v1-step2）：降堆分配与逃逸分析闭环
- `handleConn` 复用连接级 `argsBuf[:0]`，每条命令结束后 `clear(args)` 防 GC 悬持，并设高水位缩容防大命令永久膨胀。
- `readLine` 改为 `bufio.ReadSlice('\n')` 零拷贝快路径（超缓冲时平滑回退循环拼接）。
- `WriteValueBufio` 使用局部栈数组 `var buf [32]byte` + `strconv.AppendInt`；通过 `go build -gcflags="-m"` 抓出 `(*bufio.Writer).Write(b)` 内部 `io.Writer` 接口调用导致的穿透逃逸与函数级分支传染，对短头部改用 `w.WriteByte` 逐字节写入，最终将编码微基准压至 **`0 B/op, 0 allocs/op`**。

---

## 4. v0 → v1 最终对比汇总

| 指标 (`-c 50 -r 10000 -d 64`) | `v0` 基线 | `v1` 优化后 | 实测变化 | 对比真 Redis 7 |
| --- | ---: | ---: | --- | --- |
| Pipeline `-P 16` `SET` | 107.1w · P50 `0.511ms` · P99 `2.73ms` | **172.1w** · P50 `0.207ms` · P99 `2.74ms` | QPS **+60.8%**，P50 **-59.5%** | 达真 Redis 7 的 **97.1%** |
| Pipeline `-P 16` `GET` | 162.9w · P50 `0.207ms` · P99 `4.14ms` | **193.4w** · P50 `0.175ms` · P99 `3.18ms` | QPS **+18.8%**，P99 **-23.4%** | 达真 Redis 7 的 **87.2%** |
| 逐条 `SET` / `GET` | 15.2w / 15.5w（P50 `0.127/0.119ms`） | **16.3w / 17.0w**（P50 `0.111ms`） | QPS +7.5%～+9.3% | P50 追平真 Redis 7 |
| 用户态锁争抢占比（`mutex`） | 25.05%（`Store.Set` 占 24.87%） | **1.26%** | 业务锁争抢几乎清零 | — |
| 单命令堆分配（`alloc_objects`） | 6.85 次/命令 | **4.66 次/命令** | **-32%**（`extractArgs`/`ReadBytes`/`WriteValue` 归零） | — |
| `WriteValue` 微基准 | 32～33 B/op, 1～2 allocs/op | **0 B/op, 0 allocs/op** | **100% 零堆分配** | — |

---

## 5. 工程权衡与实验局限

- **后续进一步优化（`ReadCommand` 扁平化解析）**：服务端热路径绕过 `ReadValue` + `extractArgs` 中间 `[]resp.Value` 分配，直读单层 `BulkString` 数组到复用 `argsBuf`，微基准单条 `SET` 解析从 `242.7 ns/op, 333 B/op, 4 allocs/op` 降至 **`148.5 ns/op, 109 B/op, 3 allocs/op`**（耗时 -38.8%，分配字节 -67.3%）。
- **剩余堆分配权衡**：主要分布在 `readNbytes`（正文拷贝）、`bytes.Clone`（防调用方修改共享切片）及 `SET` 的 `string(key)` 转换；出于内存安全与代码可维护性考虑暂不做 `unsafe` 零拷贝。
- **统计口径与实验局限**：`MAX_MEMORY_BYTES` 淘汰预算仅统计 `key + value` 有效载荷字节数（不含 Go `map` 桶/结构体元数据开销）；压测端与服务端运行在同一台 WSL2 宿主机存在 CPU 竞争，非独立物理 Linux 节点压测；v1 压测基于纯内存子集（尚未包含持久化磁盘 IO 开销）。
