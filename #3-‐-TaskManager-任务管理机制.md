## **TaskManager 任务管理机制**

### **1. 核心数据结构**

#### **TaskEntry（任务条目）**
```cpp
struct TaskEntry {
    TaskSpecification spec_;              // 任务规格
    int32_t num_retries_left_;           // 剩余重试次数
    int32_t num_oom_retries_left_;       // OOM 失败的剩余重试次数
    bool is_canceled_;                    // 是否已取消
    absl::flat_hash_set<ObjectID> 
        reconstructable_return_ids_;      // 可重建的返回对象
    int64_t lineage_footprint_bytes_;    // 血缘占用字节数
    int num_successful_executions_;      // 成功执行次数
    rpc::TaskStatus status_;             // 任务状态
    NodeID node_id_;                     // 执行节点ID
}
```

#### **主要存储结构**
```cpp
// 可提交的任务映射表（包括待执行和已完成但可重试的任务）
absl::flat_hash_map<TaskID, TaskEntry> submissible_tasks_;

// 对象引用流管理（用于流式生成器任务）
absl::flat_hash_map<ObjectID, ObjectRefStream> object_ref_streams_;

// 流式任务的执行信号回调（用于反压机制）
absl::flat_hash_map<ObjectID, std::vector<ExecutionSignalCallback>> 
    ref_stream_execution_signal_callbacks_;
```

### **2. 任务生命周期管理**

#### **任务添加（AddPendingTask）**
```
1. 提取任务依赖
   - 按引用传递的参数 (ArgByRef)
   - 内联的对象引用 (ArgInlinedRefs)
   - Actor 任务的创建依赖

2. 为返回值创建 ObjectID
   - 增加本地引用计数
   - 添加到引用计数器
   - 设置血缘重建资格

3. 更新引用计数器
   - UpdateSubmittedTaskReferences(返回IDs, 依赖IDs)
   
4. 流式生成器特殊处理
   - 创建 ObjectRefStream
   - 初始化执行信号回调列表

5. 插入 submissible_tasks_
   - 初始状态: PENDING_ARGS_AVAIL
   - 记录任务事件
```

#### **任务完成（CompletePendingTask）**
```
1. 处理返回对象
   - 普通返回: return_objects
   - 动态返回: dynamic_return_objects (生成器)
   - 流式返回: streaming_generator_return_ids
   
2. 调用 HandleTaskReturn 存储每个返回值
   - 更新对象大小
   - 处理嵌套引用
   - 决定存储位置（内存 vs Plasma）
   
3. 更新任务状态
   - FINISHED (成功)
   - FAILED (应用错误)
   - num_pending_tasks_--
   
4. 决定是否保留血缘
   - 可重试 = num_retries_left_ != 0 && 
               有 plasma 对象仍在使用
   - 计算血缘占用空间
   - 必要时驱逐血缘

5. 流式生成器特殊处理
   - 标记流结束 (MarkEndOfStream)
   - 写入哨兵对象
   
6. 清理引用
   - RemoveFinishedTaskReferences
   - 释放依赖的引用计数
```

### **3. 任务重试机制**

#### **失败重试判断（RetryTaskIfPossible）**
```cpp
bool will_retry = false;

if (task_failed_due_to_oom) {
    // OOM 错误单独管理重试次数
    if (num_oom_retries_left > 0 || num_oom_retries_left == -1) {
        will_retry = true;
        num_oom_retries_left--;
    }
} else {
    // 节点抢占不计入重试次数
    bool is_preempted = (error == NODE_DIED && 
                        node_death_reason == PREEMPTED);
    
    if (num_retries_left > 0 || 
        (is_preempted && spec.IsRetriable()) ||
        num_retries_left == -1) {
        will_retry = true;
        if (!is_preempted) {
            num_retries_left--;
        }
    }
}
```

#### **任务重新提交（ResubmitTask）**
```
1. 检查任务状态
   - 已取消 → TASK_CANCELLED
   - 正在运行 → 如果是流式生成器，排队等待
   - 已完成/失败 → 立即重新提交
   
2. 设置任务重新提交
   - MarkRetry() 标记为重试
   - 状态 → PENDING_ARGS_AVAIL
   - 递增尝试次数
   - 从血缘占用中移除（因为现在是待执行任务）
   
3. 更新引用计数
   - UpdateResubmittedTaskReferences
   - 对已释放的对象标记为再次使用
   - 必要时重新生成和固定对象
   
4. 异步重新提交
   - async_retry_task_callback_(spec, delay_ms)
```

### **4. 流式生成器任务管理**

#### **ObjectRefStream（对象引用流）**
```cpp
class ObjectRefStream {
    int64_t next_index_ = 0;           // 下一个要读取的索引
    int64_t end_of_stream_index_ = -1; // 流结束索引
    int64_t max_index_seen_ = -1;      // 已见过的最大索引
    
    absl::flat_hash_set<ObjectID> 
        temporarily_owned_refs_;        // 临时拥有的引用
    absl::flat_hash_set<ObjectID> 
        refs_written_to_stream_;        // 已写入流的引用
}
```

#### **核心操作**

**1. TryReadNextItem (消费对象)**
```cpp
// 读取下一个对象引用（消费索引）
- 构造 ObjectID = FromIndex(task_id, 2 + next_index_)
- 如果到达流末尾 → ObjectRefEndOfStream
- 如果对象未就绪 → 返回 Nil，调用者稍后重试
- 如果对象已就绪 → 返回 ObjectID，next_index_++
```

**2. InsertToStream (写入对象)**
```cpp
// Executor 通过 HandleReportGeneratorItemReturns 报告返回值
- 检查索引是否已消费 (< next_index_)
- 检查是否已超过流末尾
- 插入到 refs_written_to_stream_
- 更新 max_index_seen_
- 调用 OwnDynamicStreamingTaskReturnRef 拥有引用
```

**3. MarkEndOfStream (标记流结束)**
```cpp
// 任务完成或失败时调用
- end_of_stream_index_ = max(next_index_, item_index)
- 创建哨兵对象 ID
- 存储哨兵对象（包含 END_OF_STREAMING_GENERATOR 错误）
```

#### **反压机制（Backpressure）**
```
Executor 侧:
1. yield 新对象 → 发送 gRPC 请求 (item_index, object_size)
2. total_generated - total_consumed > threshold
   → 阻塞线程，等待消费者回复
3. 收到回复 (total_consumed) → 恢复执行

Consumer 侧:
1. 收到报告请求
2. 计算 item_index - last_consumed_index
3. 如果 < threshold → 立即回复 (OK, total_consumed)
4. 如果 >= threshold → 保存回调，等待 TryReadNextItem 消费
5. TryReadNextItem 消费后 → 触发所有待处理的回调
```

### **5. 血缘重建（Lineage Reconstruction）**

#### **血缘保留机制**
```cpp
// 任务完成后，决定是否保留 TaskSpec
bool task_retryable = 
    num_retries_left != 0 && 
    !reconstructable_return_ids_.empty();

if (task_retryable) {
    // 保留血缘
    lineage_footprint_bytes_ = spec.ByteSizeLong();
    total_lineage_footprint_bytes_ += lineage_footprint_bytes_;
    
    // 检查是否超过限制
    if (total_lineage_footprint_bytes_ > max_lineage_bytes_) {
        // 驱逐至少一半的血缘
        reference_counter_.EvictLineage(
            total_lineage_footprint_bytes_ - max_lineage_bytes_/2);
    }
} else {
    // 删除任务条目
    submissible_tasks_.erase(task_id);
}
```

#### **对象丢失时重建**
```cpp
ObjectID 从 ReferenceCounter 触发回调
→ RemoveLineageReference
→ 查找生产该对象的 TaskID
→ ResubmitTask
→ 重新执行任务以重建对象
```

### **6. 任务状态追踪**

#### **状态转换**
```
PENDING_ARGS_AVAIL          // 等待参数可用
    ↓
PENDING_NODE_ASSIGNMENT     // 等待节点分配
    ↓
SUBMITTED_TO_WORKER         // 已提交到 Worker
    ↓
RUNNING                     // 运行中
    ↓
FINISHED / FAILED           // 完成/失败
```

#### **指标记录**
```cpp
// TaskCounter 追踪任务状态分布
task_counter_.Increment({func_name, status, is_retry});

// 上报到监控系统
task_by_state_counter_.Record(count, {
    {"State", status_name},
    {"Name", func_name},
    {"IsRetry", is_retry ? "1" : "0"},
    {"Source", "owner"}
});
```

### **7. 特殊任务处理**

#### **Actor 任务**
```cpp
// 添加 Actor 创建依赖
if (spec.IsActorTask()) {
    task_deps.push_back(spec.ActorCreationDummyObjectId());
}

// Actor 创建任务的返回对象不增加本地引用
if (!spec.IsActorCreationTask()) {
    reference_counter_.AddOwnedObject(...);
}
```

#### **已取消任务**
```cpp
void MarkTaskCanceled(const TaskID &task_id) {
    task_entry.is_canceled_ = true;
    task_entry.num_retries_left_ = 0;  // 不再重试
}
```

### **8. 内存管理与优化**

- **血缘驱逐**: 当血缘占用超过限制时，驱逐旧的任务规格
- **引用计数集成**: 与 ReferenceCounter 紧密协作管理对象生命周期
- **懒惰清理**: 任务完成后不立即删除，保留用于可能的重建
- **流式清理**: 通过 TryDelObjectRefStream 清理不再需要的流

## **总结**

TaskManager 是一个复杂的状态机，它：

1. **追踪所有提交的任务**及其依赖关系
2. **管理任务重试**（包括 OOM、节点故障、抢占等场景）
3. **协调引用计数**，决定对象何时可以删除
4. **保留血缘信息**用于对象重建
5. **支持流式生成器**，实现动态返回和反压机制
6. **记录任务状态变化**用于监控和调试

整个设计确保了 Ray 的容错性和高效的分布式执行。