## Plasma 对象存储：设计与实现分析

### 1. 整体架构

Plasma 是 Ray 的**共享内存对象存储系统**，用于在同一节点的多个进程之间高效共享大型数据对象。它由三个核心组件构成：

| 组件 | 进程 | 职责 |
|------|------|------|
| Plasma Store | 独立守护进程 | 本地对象的存储与管理 |
| Plasma Manager | 独立守护进程 | 跨节点对象传输与全局对象定位 |
| Plasma Client | 链接到 Worker 进程 | 客户端 API，与 Store/Manager 通信 |

---

### 2. Plasma Store（核心存储引擎）

定义在 plasma_store.cc 中，是一个**单线程、基于事件循环**的服务端进程。

#### 2.1 内存管理（零拷贝关键）

Plasma 使用 **定制化的 dlmalloc** 实现内存分配（malloc.cc）：

- 劫持了 dlmalloc 的 `mmap`/`munmap` 为 `fake_mmap`/`fake_munmap`
- `fake_mmap` 在 Linux 上创建 `/dev/shm/plasmaXXXXXX` 临时文件，macOS 上用 `/tmp/plasmaXXXXXX`
- 文件创建后立即 `unlink`，确保不留痕迹
- 通过 `mmap(MAP_SHARED)` 映射到内存，使其可以被多个进程共享
- 使用 `dlmemalign(BLOCK_SIZE=64, ...)` 进行 64 字节对齐分配，优化哈希计算

**零拷贝机制**：Store 通过 Unix socket 使用 `fling` 库（fling.h）将文件描述符（fd）发送给客户端，客户端再用同一 fd 做 `mmap`，从而实现共享内存的零拷贝访问。

#### 2.2 对象生命周期

对象在 Store 中有两种状态（定义在 plasma.h）：

```
PLASMA_CREATED  →  PLASMA_SEALED
    (可写)            (不可变，可被读取)
```

- **Create**: `create_object()` 分配内存，返回 fd + offset 给客户端
- **Seal**: `seal_object()` 将对象标记为不可变，通知所有订阅者
- **Get**: `process_get_request()` 支持阻塞等待 + 超时机制
- **Release**: `release_object()` 减少引用计数
- **Delete**: 仅在对象无人引用时，由驱逐策略触发

#### 2.3 驱逐策略（LRU）

定义在 eviction_policy.cc，采用 **LRU 缓存**：

- 对象 `seal` 后加入 LRU 尾部
- 对象被 `get` 使用时移出 LRU（`begin_object_access`）
- 对象 `release` 后放回 LRU（`end_object_access`）
- 空间不足时从 LRU 尾部驱逐，尝试释放至少 **20% 总容量**的空间

#### 2.4 通知机制

Store 通过 `subscribe_to_updates()` 支持发布-订阅模式。当对象被 seal 或 delete 时，通过 `push_notification()` 使用 FlatBuffers 序列化的 `ObjectInfo` 通知所有订阅者。

#### 2.5 消息处理

plasma_store.cc 是消息分发入口，处理的消息类型定义在 plasma.fbs：

`CreateRequest`, `GetRequest`, `SealRequest`, `ReleaseRequest`, `ContainsRequest`, `EvictRequest`, `SubscribeRequest`, `ConnectRequest`

---

### 3. Plasma Client（客户端库）

定义在 plasma_client.cc，链接到每个 Ray Worker 进程中。

#### 3.1 核心数据结构

```
PlasmaConnection
├── store_conn (Unix socket → Store)
├── manager_conn (Unix socket → Manager)
├── mmap_table (fd → 内存映射地址，避免重复 mmap)
├── objects_in_use (引用计数追踪)
├── release_history (延迟释放队列)
└── store_capacity (Store 总内存)
```

#### 3.2 延迟释放优化

客户端维护一个 `release_history` 队列（默认延迟 `PLASMA_DEFAULT_RELEASE_DELAY=64` 次），避免频繁 release 导致 **CPU 缓存失效**。只有当积累的内存达到 L3 缓存大小（100MB）时才真正释放。

#### 3.3 `plasma_create` 流程

1. 通过 FlatBuffers 发送 `CreateRequest` 到 Store
2. 接收 `CreateReply`，包含 fd、mmap 大小、data/metadata 偏移量
3. 通过 `recv_fd` 接收文件描述符
4. `lookup_or_mmap` 映射共享内存（复用已映射的 fd）
5. 返回指向共享内存的指针给调用者直接写入

#### 3.4 `plasma_get` 流程

1. 发送 `GetRequest`（包含 object_ids 和 timeout_ms）
2. Store 检查对象是否已 sealed：
   - 已就绪：立即返回
   - 未就绪：注册到 `object_get_requests_` 等待队列
3. 客户端接收 `GetReply` + 文件描述符，mmap 后直接访问

---

### 4. Plasma Manager（跨节点传输）

定义在 plasma_manager.cc，负责**节点间对象迁移**。

#### 4.1 核心状态

```
PlasmaManagerState
├── plasma_conn (连接本地 Store)
├── manager_connections (到远程 Manager 的连接池)
├── db (Redis 连接 → 全局对象表)
├── fetch_requests (待获取的远程对象)
├── object_wait_requests_local/remote (wait 请求追踪)
├── local_available_objects (本地可用对象缓存)
└── builder (FlatBuffers 序列化)
```

#### 4.2 Fetch 流程（获取远程对象）

1. 客户端调用 `plasma_fetch(object_ids)`
2. Manager 查询 Redis 的 `object_table` 获取对象所在节点
3. 通过 TCP 连接远程 Manager，发送 `transfer request`
4. 远程 Manager 从本地 Store 读取数据，流式发送（`process_data_chunk`，缓冲区 `BUFSIZE=4096`）
5. 本地 Manager 写入本地 Store，完成后对象在本地可用
6. 超时重试机制：每 `MANAGER_TIMEOUT=1000ms` 重试，最多 `NUM_RETRIES=5` 次

#### 4.3 Wait 机制

支持两种查询模式（plasma.h）：
- `PLASMA_QUERY_LOCAL`：只等本地 Store 有对象
- `PLASMA_QUERY_ANYWHERE`：等系统中任意节点有对象（通过对象表查询）

---

### 5. 与 Ray 的交互

#### 5.1 Local Scheduler 交互

local_scheduler.cc 中：

```cpp
// 初始化时连接 Plasma
state->plasma_conn = plasma_connect(plasma_store_socket_name,
                                     plasma_manager_socket_name, ...);
// 订阅 sealed 对象通知
int plasma_fd = plasma_subscribe(state->plasma_conn);
event_loop_add_file(loop, plasma_fd, EVENT_LOOP_READ,
                    process_plasma_notification, state);
```

Local Scheduler 通过订阅 Plasma Store 的通知来感知**任务依赖是否满足**：当一个对象 sealed 后，Local Scheduler 检查是否有等待该对象的任务可以被调度执行。

对象重建：当 `get_object` 超时后，Worker 调用 `local_scheduler_client.reconstruct_object()` 请求 Local Scheduler 重新执行生成该对象的任务。

#### 5.2 Python Worker 交互

worker.py 中的核心流程：

**`put_object`**:
```python
ray.numbuf.store_list(object_id.id(), self.plasma_client.conn, [value])
```
通过 `numbuf` 序列化 → plasma_extension.cc 的 C 绑定 → `plasma_create` + 写入 + `plasma_seal`

**`get_object`**:
```python
self.plasma_client.fetch([...])           # 触发远程获取
results = self.retrieve_and_deserialize(  # 本地 mmap 读取
    object_ids, GET_TIMEOUT_MILLISECONDS)
self.local_scheduler_client.reconstruct_object(...)  # 超时重建
```
循环获取，每 1 秒超时后请求重建，直到所有对象就绪。

#### 5.3 完整数据流

```
ray.put(value)
  → numbuf 序列化
  → plasma_create (Client → Store: 分配共享内存, 返回 fd)
  → 直接写入 mmap 共享内存 (零拷贝)
  → plasma_seal (标记不可变, 通知 Local Scheduler)

ray.get(object_id)
  → plasma_fetch (Manager 查 Redis, 触发远程传输)
  → plasma_get (Client → Store: 请求对象)
  → mmap 共享内存直接读取 (零拷贝)
  → numbuf 反序列化
```

---

### 6. 关键设计总结

| 设计特性 | 实现方式 |
|---------|---------|
| **零拷贝** | 共享内存 mmap + fd 传递（fling） |
| **不可变性** | 两阶段协议：create → seal，sealed 后只读 |
| **缓存友好** | 延迟释放 + L3 缓存大小阈值 |
| **内存管理** | 定制 dlmalloc，LRU 驱逐策略 |
| **高效序列化** | FlatBuffers 协议 + numbuf(Apache Arrow) |
| **容错** | 对象重建（通过 lineage 重新执行任务） |
| **分布式** | Manager 间 TCP 传输，Redis 全局对象表 |
| **事件驱动** | 基于 ae.c (Redis 事件循环库) 的单线程模型 |

----------------------------------------------------------

## 为什么先 fetch 再 get？

关键在于 **`fetch` 是非阻塞的**，而 **`get` (即 `plasma_get`) 会阻塞等待**。先 fetch 是一种**流水线优化（pipelining）**。

### 执行时序分析

`get_object` 的实际流程是这样的：

```
第1步: fetch(all_ids)           ← 非阻塞，立刻返回
第2步: get(all_ids, timeout=0)  ← timeout=0，立刻返回已有的结果
第3步: 对未就绪的对象循环 { reconstruct + fetch + get(timeout=1s) }
```

### 这样设计的三个原因

**1. fetch 是"发信号"，get 是"拿数据"——职责不同**

- `plasma_fetch` → 发给 **Plasma Manager**，让它去 **查 Redis 对象表 + 向远程节点发起 TCP 传输**
- `plasma_get` → 发给 **Plasma Store**，从本地共享内存拿数据

两者走的是**不同的 Unix socket**（见 plasma_client.cc 中 `PlasmaConnection` 的 `store_conn` vs `manager_conn`），完全独立。

**2. 尽早触发远程传输，减少等待时间**

如果不先 fetch，而是直接 `get` 并阻塞等待：

```
❌ 不好的方式：
  get(timeout=1s) → 等1秒 → 发现对象不在本地 → 才发 fetch → 再等传输...
```

先 fetch 再 get：

```
✅ 实际方式：
  fetch()         → 立刻启动远程传输（非阻塞，0ms）
  get(timeout=0)  → 立刻取回已在本地的对象（0ms）
  ---- 此时远程传输可能已经在并行进行了 ----
  对剩余对象: reconstruct + fetch + get(timeout=1s)
```

**fetch 提前触发了网络传输，而 `get(timeout=0)` 同时把已经在本地的对象零开销取回。**两者并行，节省了时间。

**3. fetch 对本地对象是空操作（no-op）**

从 `plasma_fetch` 的文档（plasma_client.h）可以看到：

> *"For an object that is available in the local Plasma Store, this method will not do anything."*

所以对本地已有的对象，fetch 没有任何开销。它只对**远程对象**有意义——查表 + 发起传输。而这正是需要尽早做的事情。

### 总结

```
fetch ──→ "嘿 Manager，这些对象如果不在本地，赶紧去远端拉过来"（非阻塞，启动传输）
  │
  │  同时
  ▼
get(0) ──→ "Store，把本地已有的对象立刻给我"（timeout=0，不等待）
  │
  │  对于剩余不在本地的对象
  ▼
循环 { reconstruct + fetch + get(1s) } ──→ 等远端数据到达
```

本质是一种**异步预取 + 乐观读取**的模式：先乐观地kick-off所有远程传输，再尝试本地取，最后才对真正缺失的对象进入阻塞等待。这避免了"先阻塞 get → 超时 → 才想起来要 fetch"的串行延迟。