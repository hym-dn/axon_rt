# `axon::serde` 模块详细设计文档

> 目标分层：Phase 2 — 序列化层（`modules/serialization`）  
> CMake Target：`axon::serde`（库名 `axon_serde`）  
> 命名空间：`axon::serde`  
> 依赖：仅依赖 `axon::base`（严格遵守单向依赖矩阵，不依赖 `osal`/`io`/`comm` 及三方库）

---

## 1. 设计目标与职责边界

`axon::serde` 为 AxonRT 提供车载级、无异常、热路径零隐式堆分配的序列化与反序列化底座，服务于 `axon::comm`（共享内存 / 本地 Socket / SOME/IP 帧载荷）与 `axon::soa`（Proxy / Skeleton 参数与返回值编解码）。

核心设计原则：
1. **两阶段“先算尺寸、再原地写入”模型**：通过 `SizingWriter` 干跑测算精确字节数，再由通信层分配精确大小的共享内存或发送缓冲，最后经 `IByteWriter` 直接原地写入目标缓冲，消除中间拷贝。
2. **多线格式统一抽象**：同一份结构体反射定义，可无缝切换 **SOME/IP 线格式**（大端网络序、长度前缀回填、UTF-8 BOM + NUL 字符串）与 **CompactBinary 紧凑二进制格式**（小端/可配、无多余长度前缀，适合同机 IPC）。
3. **编译期结构体反射**：基于 C++17 变参模板与折叠表达式，支持侵入式（`AXON_SERDE_FIELDS`）与非侵入式（`AXON_SERDE_EXTERNAL_FIELDS`）两种注册方式，零虚函数开销。
4. **安全边界与防畸形报文**：所有读取均做严格长度校验；对变长容器与嵌套深度设置显式上限（`max_container_elements`、`max_nesting_depth`），防止畸形长度字段引发 OOM 或栈溢出。

---

## 2. 目录结构

```text
modules/serialization/
├── CMakeLists.txt
├── include/axon/serde/
│   ├── wire_format.h     # 线格式枚举、字节序、CodecConfig 配置与预设
│   ├── buffer.h          # IByteWriter / IByteReader、BufferWriter / SizingWriter / BufferReader
│   ├── reflect.h         # 编译期反射 Trait 与 AXON_SERDE_FIELDS / EXTERNAL_FIELDS 宏
│   └── serializer.h      # Serializer / Deserializer 与 CalcSerializedSize / SerializeTo / DeserializeFrom
└── src/
    └── buffer.cpp        # BufferWriter / SizingWriter / BufferReader 非模板实现
```

---

## 3. 核心 API 与线格式契约

### 3.1 线格式与编解码配置（`wire_format.h`）
- `enum class WireFormat : std::uint8_t { kCompactBinary = 0, kSomeIp = 1, kSomeIpTlv = 2 };`
- `enum class Endianness : std::uint8_t { kBig = 0, kLittle = 1 };`
- `enum class LengthFieldWidth : std::uint8_t { kZero = 0, kOne = 1, kTwo = 2, kFour = 4 };`
- `struct CodecConfig`：
  - `CodecConfig::SomeIp()`：大端、4 字节长度前缀、字符串带 UTF-8 BOM + NUL、顶层结构体默认省略外层长度前缀（`top_level_length_prefix = false`）。
  - `CodecConfig::CompactBinary()`：小端、4 字节容器元素计数、字符串无 BOM/NUL、结构体扁平无长度前缀。
  - 安全限制：`max_container_elements`（默认 `65536`）、`max_nesting_depth`（默认 `32`）。

### 3.2 零堆分配字节流（`buffer.h`）
- `IByteWriter`：`Write(ConstByteSpan)`、`Position()`、`Seek(offset, SeekOrigin)`、`Remaining()`。
  - `BufferWriter`：绑定外部 `ByteSpan`（栈数组或共享内存块），维护 `cursor_` 与 `high_water_mark_`（支持回退 `Seek` 回填长度前缀后恢复末尾而不丢失总长度）。
  - `SizingWriter`：只推进 `cursor_` / `high_water_mark_`，不写入任何内存，供两阶段序列化测算精确字节数。
- `IByteReader`：`Read(ByteSpan)`、`Skip(size)`、`Position()`、`Seek(offset, SeekOrigin)`、`Remaining()`。
  - `BufferReader`：绑定只读 `ConstByteSpan`，提供 `Peek(size)` 零拷贝子视图。

### 3.3 编译期反射（`reflect.h`）
- 侵入式：在自定义结构体内部声明 `AXON_SERDE_FIELDS(field1, field2, ...)`，自动生成 `const` 与非 `const` 版本的 `AxonSerdeVisit(visitor)`，支持任意数量字段。
- 非侵入式：对不可修改的外部结构体使用 `AXON_SERDE_EXTERNAL_FIELDS(MyType, field1, field2, ...)` 特化 `ReflectTraits<MyType>`。

### 3.4 编解码器与类型支持（`serializer.h`）
| C++ 类型 | `kSomeIp` 线格式 | `kCompactBinary` 线格式 |
| :--- | :--- | :--- |
| `bool` | 1 字节（严格校验 `0x00`/`0x01`） | 1 字节（严格校验 `0x00`/`0x01`） |
| 定宽整数 / `enum` | 大端网络序（1/2/4/8 字节） | 小端序（1/2/4/8 字节） |
| `float` / `double` | `memcpy` 转 IEEE 754 `uint32`/`uint64` 后大端编码 | 同左，小端编码 |
| `std::array<T, N>` | 固定 N 个元素（单字节算术类型走整块拷贝快路径） | 同左 |
| `StaticVector<T, N>` / `std::vector<T>` | `[字节长度前缀][元素序列]`（支持 `Seek` 回填） | `[uint32 元素个数][元素序列]` |
| `std::string` / `std::string_view` | `[字节长度前缀][3B UTF-8 BOM][内容][1B NUL]` | `[uint32 字节数][原始字节]` |
| `std::optional<T>` | `[1B 存在标志 0/1][可选载荷]` | 同左 |
| `std::map<K, V>` | `[字节长度前缀][K, V 序列]` | `[uint32 项数][K, V 序列]` |
| 嵌套可反射结构体 | `[字节长度前缀][成员序列]`（顶层受 `top_level_length_prefix` 控制） | 扁平连续成员序列 |

### 3.5 便捷顶层入口
- `CalcSerializedSize(value, config) -> Result<std::size_t>`
- `SerializeTo(value, ByteSpan, config) -> Result<std::size_t>`
- `SerializeTo(value, IByteWriter&, config) -> Result<std::size_t>`
- `DeserializeFrom(ConstByteSpan, out, config) -> Result<std::size_t>`
- `DeserializeFrom(IByteReader&, out, config) -> Result<std::size_t>`

---

## 4. 线程安全与内存所有权

- `BufferWriter` / `BufferReader` / `Serializer` / `Deserializer` 均为轻量化单线程状态对象（不可跨线程并发共用同一实例），不拥有底层缓冲区所有权。
- 仅使用标量、`std::array`、`StaticVector` 与可反射结构体时，序列化与反序列化全程 **0 次堆内存分配**。
- 当反序列化目标包含 `std::vector` / `std::string` / `std::map` 等标准动态容器时，所有可能抛出 `std::bad_alloc` 的分配均在 `Deserializer` 内部 `try/catch` 捕获并转换为 `ErrorDomain::kSerde` 错误码，且严格受 `max_container_elements` 保护。

---

## 5. 单元测试验证矩阵

| 测试项 | 覆盖场景 |
| :--- | :--- |
| 字节流基础 | `BufferWriter` / `SizingWriter` / `BufferReader` 的 `Write`/`Read`/`Seek` 回填、`high_water_mark` 保持与越界返回 `kBufferTooSmall` |
| 标量与浮点 | 全定宽整数、负数补码、`float`/`double`（含小数/负零）、`enum class`、`bool` 在大端/小端下的字节级校验 |
| 结构体反射 | 侵入式 `AXON_SERDE_FIELDS` 与非侵入式 `AXON_SERDE_EXTERNAL_FIELDS`、多层嵌套结构体在 `SomeIp` 与 `CompactBinary` 下的两阶段测算 + 往返一致 |
| 容器与字符串 | `std::array`（含单字节快路径）、`StaticVector`、`std::vector`、`std::string`（UTF-8 BOM + NUL 与空串）、`std::optional`、`std::map` |
| 安全边界与畸形报文 | 截断报文、非法 `bool` 值（`0x02`）、超长长度前缀炸弹（超过缓冲或 `max_container_elements`）、`StaticVector` 超容、超深嵌套、目标缓冲不足 |
