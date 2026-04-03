## TaskManager 任务管理机制详解

TaskManager 运行在**任务提交者（owner）侧**，是 Ray 中负责追踪和管理所有已提交任务的核心组件。它不执行任务，而是从提交者视角管理任务的完整生命周期。

### 一、核心数据结构

#### 1. TaskEntry — 任务条目

定义在 task_manager.h 中，每个被提交的任务对应一个 `TaskEntry`：

| 字段 | 含义 |
|------|------|
| `spec_` | 完整的任务规格（函数、参数、资源等），也是**血缘重建的关键**——只要保留 spec 就能重新执行任务 |
| `num_retries_left_` | 普通错误剩余重试次数（-1 表示无限重试） |
| `num_oom_retries_left_` | OOM 错误的独立重试次数 |
| `is_canceled_` | 是否已被取消 |
| `reconstructable_return_ids_` | 存储在 Plasma 中、可通过重执行任务重建的返回对象集合 |
| `lineage_footprint_bytes_` | 该任务 spec 的序列化大小（用于血缘内存管理） |
| `num_successful_executions_` | 成功执行次数（用于判断首次执行 vs 重执行） |
| `status_` | 当前状态（名称 + TaskStatus + is_retry 三元组） |

#### 2. 主映射表

```
submissible_tasks_:  TaskID → TaskEntry
```
包含**两类**任务：
- 正在等待执行的 pending 任务
- 已完成但其 Plasma 返回对象仍在使用、可能需要通过血缘重建来恢复的任务

这是 TaskManager 最核心的数据结构。

#### 3. ObjectRefStream — 流式生成器管理

每个流式生成器（streaming generator）任务对应一个 `ObjectRefStream`，通过 `object_ref_streams_` 映射表管理（`generator_id → ObjectRefStream`）。

---

### 二、任务生命周期的五个阶段

#### 阶段 1：任务注册 — `AddPendingTask`

当 `CoreWorker` 提交任务（`SubmitTask` / `SubmitActorTask`）时，调用此方法：

1. **提取依赖**：收集所有参数的 ObjectID（按引用传递的参数 + 内联参数中嵌套的引用）
2. **注册返回对象**：为每个返回值创建 ObjectID，在 `ReferenceCounter` 中注册为 owned object（引用计数初始化为 1），并设置血缘重建资格
3. **更新引用计数**：调用 `reference_counter_.UpdateSubmittedTaskReferences(return_ids, task_deps)` 建立依赖→任务→返回值的引用链
4. **创建流**（流式生成器）：创建 `ObjectRefStream` 和执行信号回调表
5. **插入 `submissible_tasks_`**：状态设为 `PENDING_ARGS_AVAIL`，`num_pending_tasks_++`

#### 阶段 2：状态推进 — 调度过程中的状态变化

由外部调度器（`NormalTaskSubmitter` / `ActorTaskSubmitter`）驱动：

```
PENDING_ARGS_AVAIL  ──MarkDependenciesResolved──▶  PENDING_NODE_ASSIGNMENT
                                                          │
                                          MarkTaskWaitingForExecution
                                                          ▼
                                                  SUBMITTED_TO_WORKER
```

- `MarkDependenciesResolved`：所有参数就绪，可以分配节点
- `MarkTaskWaitingForExecution`：已发送到 worker，记录执行节点 `node_id`

#### 阶段 3：任务完成 — `CompletePendingTask`

Worker 执行完毕后回调此方法：

1. **处理返回对象**：遍历 `reply.return_objects()` 和 `reply.dynamic_return_objects()`，对每个对象调用 `HandleTaskReturn`：
   - 对象在 Plasma 中 → 记录位置到 `ReferenceCounter`，在内存存储中放一个 `OBJECT_IN_PLASMA` 占位符
   - 对象直接返回（小对象）→ 反序列化后放入 `in_memory_store_`
2. **决定是否保留血缘**：
   ```
   task_retryable = num_retries_left != 0 && reconstructable_return_ids_ 非空
   ```
   - **可重试**：保留 `TaskEntry` 在 `submissible_tasks_` 中，计算 `lineage_footprint_bytes_`
   - **不可重试**：从 `submissible_tasks_` 中删除
3. **血缘空间管理**：如果 `total_lineage_footprint_bytes_` 超过 `max_lineage_bytes_`，触发驱逐（释放至少一半）
4. **流式生成器**：调用 `MarkEndOfStream` 标记流结束

#### 阶段 4：任务失败与重试 — `FailOrRetryPendingTask`

这是容错机制的核心入口：

```
FailOrRetryPendingTask
    ├── RetryTaskIfPossible  （尝试重试）
    │     ├── OOM 失败：消耗 num_oom_retries_left_
    │     ├── 节点被抢占：不消耗重试次数（特殊待遇）
    │     ├── 普通失败：消耗 num_retries_left_
    │     └── num_retries_left_ == -1：无限重试
    │
    │   如果 will_retry：
    │     ├── 旧尝试状态 → FAILED
    │     ├── 新尝试状态 → PENDING_ARGS_AVAIL（带递增的 attempt_number）
    │     └── async_retry_task_callback_(spec, delay_ms)  ← 异步重新调度
    │
    └── FailPendingTask  （彻底失败）
          ├── 从 submissible_tasks_ 中删除
          ├── RemoveFinishedTaskReferences  清理引用
          └── MarkTaskReturnObjectsFailed  标记所有返回对象为错误
```

**重试延迟策略**：
- OOM 失败：指数退避（`ExponentialBackoff`，基于 `task_oom_retry_delay_base_ms`）
- 普通失败：固定延迟（`task_retry_delay_ms`）

#### 阶段 5：血缘回收 — `RemoveLineageReference`

当一个 Plasma 对象的所有**引用**（本地引用 + 提交任务引用）都释放后，`ReferenceCounter` 回调此方法：

1. 从 `reconstructable_return_ids_` 中移除该对象
2. 如果 `reconstructable_return_ids_` 为空且任务已完成 → 任务 spec 不再需要保留
3. 递归释放该任务参数的血缘引用
4. 从 `submissible_tasks_` 中删除

这是一个**递归过程**：释放 A 的血缘 → 释放产生 A 的任务的参数 → 可能触发上游任务血缘释放。

---

### 三、血缘重建（Lineage Reconstruction）

当一个 Plasma 对象丢失（如节点故障）时：

```
对象丢失 → ReferenceCounter 发现引用仍存在 
         → 调用 TaskManager::ResubmitTask(task_id)
         → 检查任务状态：
            ├── FINISHED/FAILED → SetupTaskEntryForResubmit → 重新提交
            ├── 正在运行的流式生成器 → 排队等待完成后重提交
            └── 已被取消 → 返回 TASK_CANCELLED 错误
```

`SetupTaskEntryForResubmit` 做以下事情：
- `MarkRetry()`
- 状态 → `PENDING_ARGS_AVAIL`
- `num_retries_left_--`
- 从 `total_lineage_footprint_bytes_` 中减去（因为变回 pending 任务了）

`UpdateReferencesForResubmit` 检查任务的每个依赖，如果已经被 `ray.internal.free()` 释放过的对象，调用 `TryMarkFreedObjectInUseAgain` 重新标记。

**关键设计**：重执行时，首次执行返回到 Plasma 的对象必须再次写入 Plasma（通过 `GetTaskReturnObjectsToStoreInPlasma` 判断），保证下游已经通过 Plasma 获取对象的消费者能正常工作。

---

### 四、流式生成器管理

对于 Python `yield` 式的流式生成器任务，TaskManager 通过 `ObjectRefStream` 实现了一个**有序、支持反压的对象流**：

#### ObjectID 确定性生成

```cpp
ObjectID = ObjectID::FromIndex(task_id, 2 + generator_index)
// index 1 保留给生成器任务自身的返回值
```

这意味着消费者**无需等待 executor 报告**就能预知 ObjectID。

#### 写入端（Executor 侧）

1. Executor 每 `yield` 一个对象，通过 gRPC 调用 `HandleReportGeneratorItemReturns`
2. TaskManager 将对象写入 `ObjectRefStream.InsertToStream(object_id, item_index)`
3. 调用 `OwnDynamicStreamingTaskReturnRef` 注册引用所有权
4. 调用 `HandleTaskReturn` 存储对象

#### 读取端（Consumer 侧）

`TryReadObjectRefStream`：
- 非阻塞，立即返回
- 如果 `next_index_` 处有对象 → 返回对象、`next_index_++`
- 如果没有 → 返回 `Nil`，调用者轮询重试
- 如果到达 `end_of_stream_index_` → 返回 `ObjectRefEndOfStream`

#### 反压机制

```
配置: generator_backpressure_num_objects = threshold

写入端：如果 item_index - last_consumed_index >= threshold
    → 不回复 gRPC，保存到 ref_stream_execution_signal_callbacks_
    → executor 的线程被阻塞

读取端：TryReadObjectRefStream 消费后检查
    → 如果 total_generated - total_consumed < threshold
    → 触发所有待处理的 execution_signal_callback
    → executor 恢复执行
```

#### 流结束与清理

- **正常结束**：`CompletePendingTask` 调用 `MarkEndOfStream`，在 `end_of_stream_index` 处写入哨兵对象
- **异常结束**：`MarkEndOfStream(-1)` 以当前 `next_index_` 为结束点
- **清理**：`TryDelObjectRefStream` 触发所有 pending 回调、释放未消费引用、删除流和任务元数据

---

### 五、指标与可观测性

TaskManager 通过 `TaskStatusCounter` 维护按 `(函数名, 状态, 是否重试)` 分组的计数器，每次状态变化时：
- pending 状态之间：`Swap`（转移计数）
- 进入 FINISHED/FAILED：`Increment`（累加，因为这些是终态）

同时通过 `task_event_buffer_` 记录每次状态变化事件，支持 Ray Dashboard 的任务时间线视图。

---

### 六、优雅关闭 — `DrainAndShutdown`

```cpp
void DrainAndShutdown(shutdown_callback) {
    if (num_pending_tasks_ > 0) {
        shutdown_hook_ = shutdown_callback;  // 延迟到所有任务完成
    } else {
        shutdown_callback();  // 立即关闭
    }
}
```

每次 `CompletePendingTask` / `FailPendingTask` 后调用 `ShutdownIfNeeded()` 检查是否可以触发关闭。

---

### 总结

TaskManager 是一个**以所有权（ownership）为中心**的任务状态机，核心职责：

1. **注册** — 记录任务 spec、建立返回值所有权、更新引用计数
2. **追踪** — 跟踪任务从提交到完成的状态转换
3. **容错** — 管理重试策略（普通重试 + OOM 重试 + 抢占免扣），通过保留 spec 支持血缘重建
4. **返回值分发** — 将任务结果写入内存存储或 Plasma，通知等待的消费者
5. **流式生成器** — 通过 `ObjectRefStream` 实现有序、反压的动态返回值流
6. **内存管理** — 限制血缘占用总量，必要时驱逐旧血缘