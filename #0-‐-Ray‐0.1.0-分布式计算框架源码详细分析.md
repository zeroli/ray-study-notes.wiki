## Ray 分布式计算框架源码详细分析

**版本**: 0.1.0 (早期版本)  
**语言**: Python + C++  
**许可证**: Apache 2.0

---

### 一、项目概述

Ray 是一个**灵活、高性能的分布式执行框架**，核心设计目标是让普通 Python 程序员能以最小代价将串行代码转化为分布式并行代码。它采用 **Python 前端 + C++ 后端** 的经典分层架构。

---

### 二、目录结构与各层职责

| 目录 | 语言 | 职责 |
|---|---|---|
| ray | Python | 用户 API、Worker 逻辑、序列化、Actor 系统 |
| common | C/C++ | 公共类型 (UniqueID, Task)、事件循环、Redis 状态表 |
| plasma | C++ | Plasma 分布式对象存储 |
| local_scheduler | C++ | 节点内本地调度器 |
| global_scheduler | C++ | 跨节点全局调度器 |
| numbuf | C++ | 基于 Apache Arrow 的高效序列化库 |
| examples | Python | RL 示例 (A3C, ES, Policy Gradient 等) |
| test | Python | 单元测试与集成测试 |

---

### 三、核心 Python API 层

#### 3.1 `ray.init()` — 集群初始化 (worker.py)

两种启动模式：
- **本地模式** (`redis_address=None`): 自动启动 Redis、Global Scheduler、Local Scheduler、Plasma Store/Manager 和若干 Worker 进程
- **连接已有集群**: 提供 `redis_address` 直接连接

关键参数: `num_workers`, `num_cpus`, `num_gpus`, `num_redis_shards`

#### 3.2 `@ray.remote` — 远程函数/Actor 装饰器 (worker.py)

这是 Ray 最核心的装饰器，支持两种用途：

```python
# 远程函数
@ray.remote
def f(x): return x * x

# 远程 Actor
@ray.remote
class Counter:
    def __init__(self): self.n = 0
    def increment(self): self.n += 1
```

内部实现逻辑：
1. `inspect.isfunction` → 走 `remote_function_decorator` 路径
2. `inspect.isclass` → 走 `worker.make_actor()` 路径
3. 生成 `function_id` (SHA1 哈希)
4. 创建 `func_invoker` 代理对象，`.remote()` 调用时通过 `_submit_task()` 提交到 Local Scheduler
5. 在 SCRIPT_MODE 下立即导出到 Redis，否则缓存待连接后导出

#### 3.3 `ray.put()` / `ray.get()` — 对象存取 (worker.py)

- **`put(value)`**: 通过 numbuf 序列化 → 存入 Plasma Store → 返回 `ObjectID`
- **`get(object_ids)`**: 先 `fetch` 触发远程对象传输 → 在本地 Plasma Store 中等待 → numbuf 反序列化
- 支持**超时重建**: 若对象不可用，通过 `reconstruct_object` 请求 Local Scheduler 重新执行创建该对象的任务

#### 3.4 `ray.wait()` — 非阻塞等待

等待一批 ObjectID 中有指定数量变为可用，返回 `(ready, not_ready)` 两个列表。

---

### 四、Worker 核心类 (worker.py)

`Worker` 是每个进程的核心控制对象，维护：

| 属性 | 说明 |
|---|---|
| `functions` | driver_id → {function_id → (名称, 函数)} 的二级映射 |
| `function_properties` | 每个函数的 (返回值数, CPU数, GPU数) |
| `mode` | SCRIPT_MODE / WORKER_MODE / PYTHON_MODE / SILENT_MODE |
| `plasma_client` | 连接 Plasma Store 的客户端 |
| `local_scheduler_client` | 连接 Local Scheduler 的客户端 |
| `redis_client` | 连接 Redis 的客户端 |
| `actors` | Actor ID → Actor 实例的映射 |

关键方法:
- **`submit_task()`**: 构造 `Task` 对象 → 通过 `local_scheduler_client.submit()` 提交
- **`get_object()`**: 从 Plasma 获取对象，支持重试和重建
- **`put_object()`**: 序列化后存入 Plasma
- **`store_and_register()`**: 自动注册未知类（递归最多 100 层）

---

### 五、Actor 系统 (actor.py)

#### 实现机制:

1. **Actor 创建** (`make_actor`):
   - 生成随机 `class_id` 和 `actor_id`
   - 通过 Redis Pub/Sub 发布 `actor_notifications`
   - 由 `select_local_scheduler()` 选择节点，支持 GPU 资源原子预留 (Redis WATCH/MULTI 事务)

2. **Actor 方法调用**:
   - 每个方法通过 `get_actor_method_function_id(attr)` 计算 SHA1 的 function_id
   - 通过 `ActorMethod.remote()` → `submit_task()` 提交，附带 `actor_id`
   - Local Scheduler 保证同一 Actor 的任务按序执行

3. **Actor 注册** (`fetch_and_register_actor`):
   - Worker 进程启动时，从 Redis 获取 Actor 类定义
   - 使用 pickle 反序列化类 → 创建实例 → 注册所有方法

---

### 六、C++ 核心引擎

#### 6.1 Common 公共库 (common)

- **UniqueID**: 20 字节的全局唯一 ID 系统（ObjectID, TaskID, ActorID, WorkerID 共用）
- **Task 规范** (task.h): FlatBuffers 序列化的任务描述，包含 function_id、参数列表、返回值数、资源需求
- **Event Loop** (event_loop.h): 基于 ae (Redis 事件库) 的异步事件循环
- **State Tables** (state): Redis 上的分布式状态表
  - `object_table`: 对象位置信息
  - `task_table`: 任务状态跟踪
  - `db_client_table`: 已连接客户端信息
  - `local_scheduler_table`: 各节点调度器信息
  - `actor_notification_table`: Actor 通知
  - `error_table` / `driver_table`

#### 6.2 Plasma 对象存储 (plasma)

**Plasma Store** (plasma_store.h):
- 基于**共享内存 (mmap)** 的进程间对象存储
- 支持 `create_object`, `seal_object`, `get`, `contains`, `delete` 操作
- **LRU 逐出策略** (eviction_policy.cc): 内存不足时自动逐出最久未使用的对象
- 对象生命周期: CREATED → SEALED (不可变)
- 通知机制: 对象 seal 后通知所有订阅者

**Plasma Manager** (plasma_manager.h):
- 负责跨节点对象传输 (4KB 缓冲区分块传输)
- `process_transfer()`: 发起传输请求
- `process_data()`: 接收远程数据
- 连接 Redis 维护对象位置表

#### 6.3 Local Scheduler 本地调度器 (local_scheduler)

- **核心算法** (local_scheduler_algorithm.h):
  - 两级队列: **Waiting Queue** (等待依赖) → **Dispatch Queue** (等待 Worker)
  - `handle_task_submitted()`: 新任务提交 → 检查依赖是否就绪
  - `handle_object_available()`: 依赖对象就绪 → 可能将任务移到 Dispatch Queue
  - `handle_actor_task_submitted()`: Actor 任务的特殊处理 (保序)
  - `assign_task_to_worker()`: 将任务分配给空闲 Worker
- 对象重建: `reconstruct_object()` — 若对象丢失，重新执行生成该对象的任务
- 心跳: 每 100ms 向 Redis 发送心跳

#### 6.4 Global Scheduler 全局调度器 (global_scheduler)

- 维护所有 `LocalScheduler` 的信息 (ID、心跳、负载)
- **调度策略** (global_scheduler_algorithm.h): 根据对象位置和节点负载做跨节点任务迁移
- 缓存对象位置信息 (`SchedulerObjectInfo`)
- 心跳超时检测: `NUM_HEARTBEATS_TIMEOUT * 100ms` 未收到心跳则标记节点死亡

---

### 七、序列化系统

#### 双层序列化策略:

1. **numbuf** (高性能路径): 基于 Apache Arrow 的零拷贝序列化
   - 优先尝试以字典方式展开对象字段
   - `check_serializable()` 检查类是否支持高效序列化

2. **cloudpickle** (降级路径): 对于不支持 numbuf 的对象
   - 自动检测并 fallback
   - 打印 WARNING 提醒用户

3. **白名单机制** (serialization.py):
   - `type_to_class_id`: 类型 → class_id 的映射
   - 支持自定义 serializer/deserializer

---

### 八、服务管理 (services.py)

进程类型及启动顺序:

```
Redis Server → Plasma Store → Plasma Manager → Local Scheduler 
→ Global Scheduler → Workers → Monitor → Log Monitor → Web UI
```

关键功能:
- `start_ray_head()`: 启动完整的单机 Ray 集群
- `start_ray_node()`: 启动工作节点并连接到已有集群  
- `cleanup()`: 按逆序终止所有进程 (先 SIGTERM，1 秒超时后 SIGKILL)
- `all_processes_alive()`: 健康检查
- 支持 **Valgrind profiler** 模式调试

---

### 九、监控系统

- **Monitor** (monitor.py): 订阅 Redis 的 `plasma_managers` 和 `driver_deaths` 频道，检测节点故障、标记丢失任务
- **Log Monitor** (log_monitor.py): 监控各进程日志文件，通过 Redis 汇聚日志

---

### 十、示例应用 (examples)

| 示例 | 技术 | 说明 |
|---|---|---|
| **A3C** | TensorFlow + Actor | 异步优势演员-评论家 RL 算法 |
| **Evolution Strategies** | NumPy + Remote Function | OpenAI ES 的分布式实现 |
| **Policy Gradient** | TensorFlow | 策略梯度 RL |
| **ResNet** | TensorFlow | 分布式图像分类 |
| **Hyperopt** | — | 分布式超参数搜索 |
| **LBFGS** | — | 分布式 L-BFGS 优化 |
| **RL Pong** | — | Pong 游戏 RL 训练 |

---

### 十一、构建系统

- **C++ 层**: CMake 构建，依赖 FlatBuffers (消息协议) + hiredis (Redis 客户端) + Apache Arrow
- **Python 层**: setuptools，setup.py 的 `install` 命令先调用 build.sh 编译 C++ 组件
- **Docker**: 三层 Docker 镜像 (base-deps → deploy → examples)
- **VS Projects**: 提供 Windows Visual Studio 解决方案 (Ray.sln)

---

### 十二、关键设计模式总结

1. **全局唯一 ID 系统**: 20 字节 SHA256/随机 ID 统一标识所有实体
2. **两级调度**: Local Scheduler (节点内) + Global Scheduler (跨节点)，减少调度延迟
3. **共享内存对象存储**: Plasma 基于 mmap 实现零拷贝数据共享
4. **Redis 作为控制平面**: 所有元数据、任务状态、心跳、Pub/Sub 通知
5. **容错重建**: 对象丢失时自动重新执行对应任务的 lineage-based 容错
6. **透明降级序列化**: numbuf (高性能) → dict 展开 → pickle (兼容)
7. **Actor 有状态计算**: 通过 Redis Pub/Sub 固定 Actor 到节点，保证方法调用顺序