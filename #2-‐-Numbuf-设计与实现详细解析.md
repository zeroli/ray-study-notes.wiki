## Numbuf 设计与实现详细解析

### 一、Numbuf 是什么

Numbuf 是 Ray 早期版本中的**序列化层**，负责将 Python 对象高效地序列化为基于 [Apache Arrow](https://arrow.apache.org/) 的列式内存格式，并与 **Plasma 共享内存对象存储**无缝集成，实现跨进程零拷贝数据共享。

---

### 二、分层架构

Numbuf 分为四层：

| 层级 | 位置 | 职责 |
|------|------|------|
| **Python 接口层** | ray/numbuf/\_\_init\_\_.py | 暴露 `serialize_list`, `store_list`, `retrieve_list` 等 API |
| **CPython 扩展层** | pynumbuf/numbuf.cc | 桥接 Python 与 C++，管理 Arrow 胶囊对象，与 Plasma 交互 |
| **适配器层** | adapters/python.cc, numpy.cc, scalars.h | 将各种 Python 类型映射到 Arrow 类型 |
| **核心 C++ 层** | sequence.h / sequence.cc, dict.h / dict.cc | 基于 Arrow 构建异构集合的 Builder |

---

### 三、核心数据结构

#### 1. `SequenceBuilder` — 异构序列构建器

定义在 sequence.h，它的核心思想是使用 **Arrow Dense UnionArray** 来表示 Python 中的异构列表/元组。

```
Arrow UnionArray 结构：
  types_   : Int8Array   → 每个元素的类型标签 (bool=0, int=1, string=2 ...)
  offsets_ : Int32Array  → 每个元素在对应类型子数组中的偏移
  children : [BoolArray, Int64Array, StringArray, FloatArray, DoubleArray, 
              BinaryArray, Int32Array(tensor_indices), StructArray(list/tuple/dict)]
```

每种 Python 标量类型对应一个独立的 Arrow Builder：

| Python 类型 | Builder 字段 | Arrow 类型 |
|-------------|-------------|-----------|
| `None` | `nones_` (null bitmap) | NullType |
| `bool` | `bools_` | BooleanType |
| `int` | `ints_` | Int64Type |
| `bytes` | `bytes_` | BinaryType |
| `str` | `strings_` | StringType |
| `float` | `floats_` / `doubles_` | FloatType / DoubleType |
| `np.ndarray` | `tensor_indices_` | Int32Type (索引) |
| `list` / `tuple` / `dict` | 递归嵌套 | ListArray → StructArray |

关键的 `UPDATE` 宏 (sequence.cc) 实现了**惰性标签分配**——每种类型的 tag 在第一次出现时才被分配：

```cpp
#define UPDATE(OFFSET, TAG)
  if (TAG == -1) { TAG = num_tags; num_tags += 1; }
  RETURN_NOT_OK(offsets_.Append(OFFSET));
  RETURN_NOT_OK(types_.Append(TAG));
```

#### 2. `DictBuilder` — 字典构建器

定义在 dict.h，本质是两个 `SequenceBuilder`（`keys_` 和 `vals_`）的组合，最终输出一个 Arrow `StructArray`，包含 `"keys"` 和 `"vals"` 两个字段。

---

### 四、序列化流程 (Python → Arrow)

以 `ray.numbuf.serialize_list([{"hello": [1, 2.0, np.array([3,4])]}])` 为例：

**步骤 1：Python 入口** — numbuf.cc

```python
# Python 侧调用
size, capsule = ray.numbuf.serialize_list([{"hello": [1, 2.0, np.array([3,4])]}])
```

C++ 侧接收一个 PyList，调用 `SerializeSequences()`。

**步骤 2：递归序列化** — python.cc

`append()` 根据 Python 类型分发：
- `PyBool_Check` → `builder.AppendBool()`
- `PyLong_Check` → `builder.AppendInt64()`
- `PyFloat_Check` → `builder.AppendDouble()`
- `PyList_Check` → `builder.AppendList(size)`, 子列表压入 `sublists` 栈
- `PyDict_Check` → `builder.AppendDict(size)`, 子字典压入 `subdicts` 栈
- `PyArray_Check` → `SerializeArray()` — 将 ndarray 作为 **Tensor** 追加
- 其他类型 → 调用用户注册的 `numbuf_serialize_callback`

**步骤 3：递归展开嵌套结构** — python.cc

```cpp
// 先序列化当前层所有元素，收集子列表/子元组/子字典
for (item in sequence):
    append(item, builder, sublists, subtuples, subdicts, tensors)

// 再递归处理嵌套层（最大深度 100）
if sublists.size() > 0:
    SerializeSequences(sublists, depth+1, &list_data, tensors)
if subdicts.size() > 0:
    SerializeDict(subdicts, depth+1, &dict_data, tensors)

// 最终调用 builder.Finish(list_data, tuple_data, dict_data, &out)
```

**步骤 4：Tensor 处理** — numpy.cc

NumPy 数组不会被展平成标量序列，而是：
1. 在 `SequenceBuilder` 中记录 tensor 索引 (`builder.AppendTensor(tensors_out.size())`)
2. 将 ndarray 引用追加到 `tensors_out` 向量
3. 最终写入时，RecordBatch 后面紧跟 Arrow IPC Tensor 格式

**步骤 5：写入二进制格式** — numbuf.cc

```
存储布局:
| int64: batch_size | Arrow IPC RecordBatch | Tensor 1 | Tensor 2 | ... |
  ←LENGTH_PREFIX→    ←─── batch_size 字节 ──→  ←── 追加的 ndarray 数据 ──→
```

---

### 五、反序列化流程 (Arrow → Python)

numbuf.cc → `DeserializeList()` → `get_value()`

核心在 python.cc：读取 UnionArray 的 type tag 和 offset，根据 Arrow 类型还原 Python 对象：

```cpp
switch (arr->type()->id()) {
  case Type::BOOL:   → PyBool_FromLong(...)
  case Type::INT64:  → PyInt_FromLong(...)
  case Type::STRING: → PyUnicode_FromStringAndSize(...)
  case Type::STRUCT: → 递归 DeserializeList / DeserializeTuple / DeserializeDict
  case Type::INT32:  → DeserializeArray (tensor → ndarray, 标记为 immutable)
}
```

NumPy 数组反序列化时 (numpy.cc)，通过 `arrow::py::TensorToNdarray` 进行**零拷贝转换**，并将结果标记为只读：

```cpp
RETURN_NOT_OK(py::TensorToNdarray(*tensors[index], base, out));
PyObject_SetAttrString(flags, "writeable", Py_False);  // immutable!
```

---

### 六、与 Plasma 的集成

这是 numbuf 的最重要功能——把序列化数据直接写入共享内存。

#### 存储：`store_list()` (numbuf.cc)

```
Python: ray.numbuf.store_list(object_id, plasma_conn, [value])

C++ 流程:
1. SerializeSequences([value]) → Arrow Array + Tensors
2. make_batch(array) → RecordBatch
3. MockBufferStream 计算总大小
4. plasma_create(conn, id, size, ..., &data)  ← 在共享内存中分配
5. FixedBufferStream(data) → write_batch_and_tensors  ← 并行 memcpy 写入
6. plasma_release(conn, id) + plasma_seal(conn, id)  ← 密封，其他进程可读
```

#### 读取：`retrieve_list()` (numbuf.cc)

```
Python: results = ray.numbuf.retrieve_list(object_ids, plasma_conn, timeout)

C++ 流程:
1. plasma_get(conn, ids, num_ids, timeout, buffers)  ← 可能阻塞等待
2. read_batch_and_tensors(buffer.data, buffer.size)   ← 零拷贝读取
3. DeserializeList(batch→column(0), ..., tensors)     ← 还原 Python 对象
4. 返回 [(object_id, python_object), ...]
```

关键点：**零拷贝**。`FixedBufferStream` 直接指向 Plasma 共享内存，Arrow 的 `Buffer` 只是包装了指针而不复制数据。NumPy 数组的 `base` 对象指向一个 PyCapsule，其析构函数自动调用 `plasma_release`。

---

### 七、并行内存拷贝优化

memory.h 类对大于 1MB 的数据使用**多线程并行拷贝**（默认 8 线程，64 字节对齐）：

```
数据布局: | prefix (非对齐头部) | chunk × num_threads | suffix (非对齐尾部) |
线程分配: 每个线程负责一个 chunk，主线程处理 prefix 和 suffix
```

---

### 八、自定义序列化回调机制

通过 `register_callbacks(serialize, deserialize)` 注册回调，处理 numbuf 无法直接识别的类型。

serialization.py 中的实现：

```python
# 序列化: 将自定义对象转为带 "_pytype_" 键的字典
def serialize(obj):
    class_id = type_to_class_id[type(obj)]
    result = dict(obj.__dict__, **{"_pytype_": class_id})
    return result

# 反序列化: 遇到含 "_pytype_" 的字典时触发
def deserialize(serialized_obj):
    cls = whitelisted_classes[serialized_obj["_pytype_"]]
    obj = cls.__new__(cls)
    obj.__dict__.update(serialized_obj)
    return obj
```

---

### 九、完整交互示例

```python
import ray
import numpy as np

ray.init()

# === 示例 1: 本地序列化/反序列化 ===
data = [1, "hello", 3.14, [True, None], {"key": np.array([1,2,3])}]
size, capsule = ray.numbuf.serialize_list(data)
# size = 序列化后的字节数, capsule = PyCapsule("arrow") 包装的 RayObject

result = ray.numbuf.deserialize_list(capsule)
# result == data (numpy arrays 标记为 immutable)

# === 示例 2: 通过 Plasma 共享内存存取 ===
# ray.worker 内部实现:
object_id = ray.put([1, 2, np.zeros((100, 100))])  
#  ↓ 内部调用
#  ray.numbuf.store_list(object_id.id(), plasma_conn, [value])
#    → SerializeSequences → plasma_create → write → plasma_seal

value = ray.get(object_id)
#  ↓ 内部调用
#  ray.numbuf.retrieve_list([object_id.id()], plasma_conn, timeout)
#    → plasma_get → read_batch_and_tensors → DeserializeList
#    → numpy array 零拷贝映射到共享内存

# === 示例 3: 自定义类序列化 ===
class MyModel:
    def __init__(self, weights):
        self.weights = weights

# Ray 自动注册类，或手动:
ray.serialization.add_class_to_whitelist(MyModel, b"MyModel")
ray.serialization.set_callbacks()

obj_id = ray.put(MyModel(np.random.randn(10)))
model = ray.get(obj_id)  # model.weights 完好恢复
```

---

### 十、设计亮点总结

1. **Arrow 列式格式** — 使用 Dense UnionArray 优雅表示 Python 异构集合，天然支持嵌套
2. **Tensor 分离存储** — ndarray 不拆散为标量，而是以 Arrow Tensor 附加在 RecordBatch 后面，保持内存连续性
3. **零拷贝 + 共享内存** — 与 Plasma 集成后，`retrieve_list` 返回的 ndarray 直接映射到共享内存页，多个 Worker 共享同一份物理内存
4. **并行 memcpy** — 大块数据写入时使用多线程对齐拷贝，充分利用内存带宽
5. **可扩展回调** — 通过 `register_callbacks` 机制支持任意自定义 Python 类型的序列化，fallback 到 pickle