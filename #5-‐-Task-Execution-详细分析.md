## Task Execution 详细分析

Task Execution 是 CoreWorker 中负责**接收、排队和执行**任务的子系统，运行在 **executor（worker）侧**，与运行在 **owner（submitter）侧** 的 TaskManager 形成对偶。

---

### 一、整体架构

```
Remote Submitter                        Local Worker (Executor)
     │                                       │
     │  PushTaskRequest (gRPC)               │
     ├──────────────────────────────────────►│
     │                                       │
     │                        ┌──────────────┴──────────────┐
     │                        │  CoreWorker::HandlePushTask  │
     │                        └──────────┬──────────────────┘
     │                                   │
     │                    ┌──────────────▼──────────────┐
     │                    │  TaskReceiver::              │
     │                    │  QueueTaskForExecution       │
     │                    └──────────┬──────────────────┘
     │                               │
     │              ┌────────────────┼────────────────────┐
     │              ▼                ▼                     ▼
     │    NormalTaskQueue   OrderedActorQueue    UnorderedActorQueue
     │              │                │                     │
     │              ▼                ▼                     ▼
     │          Execute          BoundedExecutor       FiberState/
     │          Callback         (Thread Pool)      BoundedExecutor
     │              │                │                     │
     │              └────────────────┴─────────────────────┘
     │                               │
     │                    ┌──────────▼──────────────┐
     │                    │ CoreWorker::ExecuteTask  │
     │                    └──────────┬──────────────┘
     │                               │
     │                    ┌──────────▼──────────────┐
     │                    │ Language Frontend        │
     │                    │ task_execution_callback  │
     │                    └──────────┬──────────────┘
     │                               │
     │                    ┌──────────▼──────────────┐
     │                    │ SerializeReturnObject    │
     │  PushTaskReply     │ → ReturnObject proto     │
     │◄───────────────────┴─────────────────────────┘
```

---

### 二、核心组件

#### 1. TaskReceiver — 任务接收与路由

定义在 task_receiver.h，是 Task Execution 的入口。

**关键成员**：
| 成员 | 作用 |
|------|------|
| `task_handler_` | 实际执行任务的回调（绑定到 `CoreWorker::ExecuteTask`） |
| `normal_task_execution_queue_` | 普通任务队列 |
| `actor_task_execution_queues_` | Actor 任务队列（按 CallerWorkerID 分组） |
| `pool_manager_` | 线程池并发组管理器 |
| `fiber_state_manager_` | Fiber（协程）并发组管理器（asyncio actor 专用） |

#### 2. TaskToExecute — 任务执行封装

定义在 common.h，封装一个待执行任务的所有状态：

```cpp
class TaskToExecute {
    std::function<void(const TaskSpecification &)> execute_callback_;  // 执行
    std::function<void(const TaskSpecification &, const Status &)> cancel_callback_; // 取消
    TaskSpecification task_spec_;
    std::vector<rpc::ObjectReference> pending_dependencies_;  // 待解析依赖
    bool dependencies_resolved_;
};
```

唯一保证：`execute_callback_` 和 `cancel_callback_` **只会调用其中一个**。

#### 3. TaskExecutionResult — 执行结果

```cpp
struct TaskExecutionResult {
    std::string actor_repr_name;           // Actor 的 __repr__ 名
    std::string application_error;          // 应用层错误
    bool is_retryable_error = false;       // 是否可重试
    std::vector<(ObjectID, RayObject)> return_objects;           // 静态返回对象
    std::vector<(ObjectID, RayObject)> dynamic_return_objects;   // 动态返回对象
    std::vector<(ObjectID, bool)> streaming_generator_returns;   // 流式生成器返回
};
```

---

### 三、任务接收与入队

#### HandlePushTask（CoreWorker 入口）

`HandlePushTask` 在 `io_service_` 线程上被调用，根据任务类型采取不同策略：

**普通任务（Normal Task）**：
```
1. 立即入队到 NormalTaskExecutionQueue（可以在 io_service_ 线程操作）
2. post 一个 ExecuteQueuedNormalTasks 到 task_execution_service_
   → 保证任务在 task_execution_service_ 事件循环上执行
```

**Actor 任务**：
```
1. post 整个 QueueTaskForExecution 到 task_execution_service_
   → 保证入队和执行都在同一个事件循环上（线程安全）
2. 在 task_execution_service_ 上完成入队和调度
```

**Actor 创建任务**：
```
1. 设置 worker_context 的 actor_id
2. 调用 SetupActor(...) 配置并发模式
3. 作为普通任务入队（因为创建只执行一次）
```

#### QueueTaskForExecution（TaskReceiver 路由）

```cpp
void QueueTaskForExecution(request, reply, send_reply_callback) {
    // 1. 构造 execute_callback（调用 task_handler_ → ExecuteTask）
    // 2. 构造 cancel_callback（回复取消状态）
    
    if (task_spec.IsActorCreationTask()) {
        SetupActor(is_asyncio, max_concurrency, allow_ooo);
        normal_task_execution_queue_->EnqueueTask(...);
        
    } else if (task_spec.IsActorTask()) {
        // 按 CallerWorkerId 选择队列（懒创建）
        if (allow_out_of_order_execution_) {
            → UnorderedActorTaskExecutionQueue
        } else {
            → OrderedActorTaskExecutionQueue
        }
        queue->EnqueueTask(seq_no, client_processed_up_to, task);
        
    } else {
        normal_task_execution_queue_->EnqueueTask(...);
    }
}
```

---

### 四、三种执行队列

#### 1. NormalTaskExecutionQueue — 普通任务队列

最简单的 FIFO 双端队列：

```cpp
class NormalTaskExecutionQueue {
    std::deque<TaskToExecute> pending_normal_tasks_;
};
```

- **EnqueueTask**：`push_back`
- **ExecuteQueuedTasks**：循环 `pop_front` 并执行，**串行执行**（每次只执行一个）
- **CancelTaskIfFound**：反向查找并移除
- 无依赖等待、无排序保证、无并发控制

#### 2. OrderedActorTaskExecutionQueue — 有序 Actor 队列

保证**按提交顺序**执行 actor 任务，是**默认的 actor 执行模式**。

**核心数据结构**：
```cpp
btree_map<int64_t, TaskToExecute> pending_actor_tasks_;  // seq_no → task
std::list<TaskToExecute> pending_retry_actor_tasks_;     // 重试任务（无需排序）
absl::flat_hash_set<int64_t> seq_no_to_skip_;           // 重试覆盖的 seq_no
int64_t next_seq_no_ = 0;                                // 下一个要执行的 seq_no
```

**入队流程**：
```
EnqueueTask(seq_no, client_processed_up_to, task):
1. 更新 next_seq_no_ = max(next_seq_no_, client_processed_up_to + 1)
   （客户端告知已处理到哪里，跳过旧任务）

2. 如果是重试任务 → 放入 pending_retry_actor_tasks_
   同时记录 seq_no_to_skip_（该 seq_no 的原始任务可跳过）

3. 如果有依赖未就绪 → AsyncWait 等待依赖
   依赖就绪后 → MarkDependenciesResolved() + ExecuteQueuedTasks()

4. 调用 ExecuteQueuedTasks()
```

**执行调度 ExecuteQueuedTasks**：
```
1. 清理过时任务（seq_no < next_seq_no_ 的任务 → Cancel）

2. 执行所有就绪的重试任务（无需等待排序）

3. 按顺序执行 pending_actor_tasks_：
   while (head.seq_no == next_seq_no_ && dependencies_resolved) {
       ExecuteRequest(task)
       next_seq_no_++
   }
   // 如果跳过已被重试覆盖的 seq_no
   if (seq_no_to_skip_.contains(next_seq_no_)) {
       next_seq_no_++
   }

4. 如果队首任务依赖已就绪但 seq_no 不匹配 → 设置超时定时器
   超时后取消所有待处理任务（防止永久等待）
```

**ExecuteRequest**：
```cpp
void ExecuteRequest(TaskToExecute &&request) {
    auto pool = pool_manager_->GetExecutor(concurrency_group, function_descriptor);
    if (pool == nullptr) {
        // 无并发组 → 在当前线程直接执行
        AcceptRequestOrRejectIfCanceled(task_id, request);
    } else {
        // 有并发组 → 提交到线程池
        pool->Post([...] { AcceptRequestOrRejectIfCanceled(task_id, request); });
    }
}
```

#### 3. UnorderedActorTaskExecutionQueue — 无序 Actor 队列

用于 **asyncio actor** 和显式设置 `max_concurrency > 1` 的 actor，**不保证按提交顺序执行**。

**关键设计 — 同一任务的多次尝试**：
```
EnqueueTask(seq_no, client_processed_up_to, task):
1. 如果同一 task_id 已有正在执行的尝试 → 排队等待
   - 如果已有排队的尝试 → 保留 attempt_number 更大的
   - 不并发执行同一任务（用户代码可能不支持）

2. 否则直接 RunRequest
```

**RunRequest**：
```
如果有依赖 → AsyncWait → 依赖就绪后 RunRequestWithResolvedDependencies
否则 → 立即 RunRequestWithResolvedDependencies
```

**RunRequestWithResolvedDependencies**：
```
if (is_asyncio_) {
    fiber = fiber_state_manager_->GetExecutor(concurrency_group, fd);
    fiber->EnqueueFiber([...] { AcceptRequestOrRejectIfCanceled(...); });
} else {
    pool = pool_manager_->GetExecutor(concurrency_group, fd);
    pool->Post([...] { AcceptRequestOrRejectIfCanceled(...); });
}
```

---

### 五、并发执行基础设施

#### 1. ConcurrencyGroupManager — 并发组管理器

模板类，可管理 `BoundedExecutor`（线程池）或 `FiberState`（协程）：

```
Actor定义:
@ray.remote(concurrency_groups={"io": 4, "compute": 2})
class MyActor:
    @ray.method(concurrency_group="io")
    def io_task(self): ...

ConcurrencyGroupManager内部:
  name_to_executor_index_:  {"io" → Executor(4), "compute" → Executor(2)}
  functions_to_executor_index_:  {"io_task" → Executor(4)}
  default_executor_:  Executor(default_max_concurrency)
```

**路由逻辑**：
1. 如果 `concurrency_group_name` 非空 → 按名称查找
2. 否则按 `function_descriptor` 查找
3. 都没有 → 返回 `default_executor_`
4. 如果 default 也是 nullptr（max_concurrency=1 且无其他组）→ 在主线程执行

#### 2. BoundedExecutor — 有界线程池

```cpp
class BoundedExecutor {
    boost::asio::io_context io_context_;
    std::vector<std::thread> threads_;  // max_concurrency 个线程
    
    void Post(std::function<void()> fn) {
        io_context_.post(fn);  // 非阻塞投递
    }
};
```

- 每个线程在创建时调用 `initialize_thread_callback`（初始化 Python 解释器等）
- 线程数等于该并发组的 `max_concurrency`

#### 3. FiberState — 协程状态（asyncio actor 专用）

```cpp
class FiberState {
    FiberChannel channel_;          // boost::fibers 无缓冲通道
    FiberRateLimiter rate_limiter_; // 信号量（限制并发数）
    std::thread fiber_runner_thread_;
    
    void EnqueueFiber(std::function<void()> fn) {
        channel_.push([fn, &rate_limiter_] {
            rate_limiter_.Acquire();  // 等待信号量
            fn();                     // 执行任务
            rate_limiter_.Release();  // 释放信号量
        });
    }
};
```

工作原理：
1. 一个专用线程运行 fiber scheduler
2. 新任务通过 `channel_` 发送给 fiber 线程
3. 每个任务创建一个 `boost::fiber`
4. `FiberRateLimiter` 限制同时运行的 fiber 数量为 `max_concurrency`
5. Fiber 可以在 `await` 点让出执行权，实现真正的异步并发

---

### 六、核心执行流程 — CoreWorker::ExecuteTask

这是所有任务的**实际执行入口**，无论普通任务还是 actor 任务最终都会调用它：

#### 第 1 步：获取和固定参数

```cpp
GetAndPinArgsForExecutor(task_spec, &args, &arg_refs, &borrowed_ids)
```

对每个参数：

- **按引用传递**（`ArgByRef`）：
  1. 增加本地引用计数（`AddLocalReference`）
  2. 添加借用关系（`AddBorrowedObject`）
  3. 在内存存储放 `OBJECT_IN_PLASMA` 占位符
  4. 从 Plasma 获取实际数据（`plasma_store_provider_->Get`）

- **内联传递**（pass-by-value）：
  1. 直接从 TaskSpec 中取出 data 和 metadata
  2. 对内联引用的 ObjectID 增加借用关系
  3. Python worker 需要额外拷贝数据（防止内存损坏）

如果获取参数失败（通常意味着 Raylet 已经崩溃），worker 直接退出。

#### 第 2 步：状态更新

```cpp
task_queue_length_ -= 1;
num_executed_tasks_ += 1;
task_counter_.MovePendingToRunning(func_name, is_retry);
// 记录 RUNNING 状态事件
worker_context_->SetCurrentTask(task_spec);
running_tasks_.emplace(task_spec.TaskId(), task_spec);
```

#### 第 3 步：调用语言前端

```cpp
Status status = options_.task_execution_callback(
    caller_address, task_type, task_name, func,
    required_resources, args, arg_refs,
    debugger_breakpoint, retry_exception_allowlist,
    return_objects, dynamic_return_objects,
    streaming_generator_returns,
    creation_task_exception_pb_bytes,
    is_retryable_error, actor_repr_name, application_error,
    concurrency_groups, concurrency_group_name,
    is_reattempt, is_streaming_generator, ...);
```

`task_execution_callback` 由语言前端注册（Python 中是 `_execute_task`），负责：
1. 反序列化参数
2. 反射找到并调用用户函数
3. 序列化返回值到 `return_objects`
4. 捕获异常到 `application_error`

#### 第 4 步：清理借用关系

```cpp
// 解除借用的引用
reference_counter_->PopAndClearLocalBorrowers(borrowed_ids, borrowed_refs, &deleted);
// dynamic_return_objects 同理
memory_store_->Delete(deleted);
```

`borrowed_refs` 会通过 `PushTaskReply` 回传给 owner，告知哪些对象仍被借用。

#### 第 5 步：清理执行状态

```cpp
running_tasks_.erase(task_spec.TaskId());
canceled_tasks_.erase(task_spec.TaskId());
resource_ids_.clear();  // 普通任务释放资源
task_counter_.MoveRunningToFinished(func_name, is_retry);
```

#### 第 6 步：特殊退出处理

```cpp
if (status.IsCreationTaskError())     → Exit(USER_ERROR, ...)  // Actor __init__ 异常
if (status.IsIntentionalSystemExit()) → Exit(INTENDED_USER_EXIT, ...)  // ray.actor.exit_actor()
if (status.IsUnexpectedSystemExit())  → Exit(SYSTEM_ERROR, ...)
```

---

### 七、ReturnObject 序列化

用户选中的 `SerializeReturnObject` 函数负责将执行结果打包为 protobuf：

```cpp
void SerializeReturnObject(object_id, return_object, return_object_proto) {
    // 1. 设置对象 ID 和大小
    proto->set_object_id(object_id.Binary());
    proto->set_size(return_object->GetSize());
    
    // 2. 判断存储位置
    if (data->IsPlasmaBuffer()) {
        // 大对象：已在 Plasma 中，只标记位置
        proto->set_in_plasma(true);
    } else {
        // 小对象：内联在 gRPC 回复中
        proto->set_data(data->Data(), data->Size());
        proto->set_metadata(metadata->Data(), metadata->Size());
    }
    
    // 3. 嵌套引用
    for (nested_ref : return_object->GetNestedRefs()) {
        proto->add_nested_inlined_refs()->CopyFrom(nested_ref);
    }
    
    // 4. 直接传输元数据（GPU 对象等）
    if (direct_transport_metadata.has_value()) {
        proto->set_direct_transport_metadata(*direct_transport_metadata);
    }
}
```

**关键决策：内联 vs Plasma**：
- 在 `AllocateReturnObject` 中决定：
  - `data_size < max_direct_call_object_size_` 且累计不超过 `task_rpc_inlined_bytes_limit` → 内联（`LocalMemoryBuffer`）
  - 否则 → 写入 Plasma（`CreateExisting`）

---

### 八、任务取消

#### 普通任务取消

```
CancelQueuedNormalTask(task_id)
→ 在队列中反向查找 task_id
→ 找到则移除并调用 cancel_callback
→ 返回 true/false
```

#### Actor 任务取消

```
CancelQueuedActorTask(caller_worker_id, task_id)
→ 找到对应 caller 的队列
→ CancelTaskIfFound(task_id)
   → 在 pending_task_id_to_is_canceled 中标记 is_canceled = true
   → 下次 AcceptRequestOrRejectIfCanceled 检查时会调用 Cancel
```

**两阶段取消**：标记 → 执行前检查，不会中断正在执行的任务（除非 async actor 支持中断）。

---

### 九、完整生命周期 — 一个 Actor 任务的旅程

```
1. Submitter 发送 PushTaskRequest (gRPC)
   ┌─ seq_no=5, task_spec, resource_mapping ─┐

2. HandlePushTask (io_service_ 线程)
   ├── 验证 worker_id
   ├── task_queue_length_++
   ├── task_counter_.IncPending("my_func", is_retry)
   └── post 到 task_execution_service_

3. QueueTaskForExecution (task_execution_service_ 线程)
   ├── 构造 execute_callback 和 cancel_callback
   ├── 选择队列（Ordered/Unordered by allow_out_of_order_execution_）
   └── queue->EnqueueTask(seq_no=5, client_processed_up_to=3, task)

4. OrderedActorTaskExecutionQueue::EnqueueTask
   ├── 放入 pending_actor_tasks_[5]
   ├── 如果有依赖 → AsyncWait 等待
   └── ExecuteQueuedTasks()
        ├── 等待 next_seq_no_==5
        └── ExecuteRequest → pool->Post(...)

5. BoundedExecutor 工作线程
   └── AcceptRequestOrRejectIfCanceled
        ├── 检查 is_canceled → 否
        └── request.Execute()  → execute_callback(task_spec)

6. execute_callback → task_handler_ → CoreWorker::ExecuteTask
   ├── GetAndPinArgsForExecutor (从 Plasma 获取参数)
   ├── task_counter_.MovePendingToRunning
   ├── options_.task_execution_callback (Python 执行用户代码)
   ├── PopAndClearLocalBorrowers (清理借用)
   └── task_counter_.MoveRunningToFinished

7. HandleTaskExecutionResult
   ├── SerializeReturnObject (序列化返回值)
   ├── 设置 reply.is_application_error, streaming_generator_returns
   └── send_reply_callback (返回 PushTaskReply)

8. Submitter 收到 PushTaskReply
   └── TaskManager::CompletePendingTask → 存储结果
```

---

### 总结

Task Execution 子系统的设计要点：

| 维度 | 设计 |
|------|------|
| **线程模型** | `task_execution_service_` 是主事件循环；并发 actor 使用独立线程池或 fiber |
| **排序保证** | 有序队列按 `seq_no` 严格排序；无序队列按依赖就绪即执行 |
| **并发模型** | 普通任务串行；Actor 通过 `ConcurrencyGroupManager` 支持线程池/协程两种并发 |
| **依赖解析** | Actor 任务通过 `ActorTaskExecutionArgWaiter` 异步等待大参数就绪 |
| **返回值传递** | 小对象内联在 gRPC 回复中；大对象写入 Plasma 只传标记 |
| **取消机制** | 两阶段：先标记，执行前检查；不中断正在执行的同步任务 |
| **容错** | 重试任务不受排序约束；同一任务多次 attempt 去重（保留最新） |