# 复制日志状态机接口草案

建议导入名为 `distributed_raft`。以下为讨论用伪签名，未承诺 K ABI。

```text
apply_entry(input, options) -> Result
raft_diagnostic(error) -> Diagnostic
```

| 契约 | 含义 |
| --- | --- |
| 输入 | 节点事件与逻辑时钟，首个夹具使用「为复制日志状态机构造最小有效节点事件与逻辑时钟，调用 apply_entry。对照组覆盖三节点互换消息并重放最后一条」 |
| 成功 | 返回副本状态及决议，可按[验收用例](ACCEPTANCE.md)复核 |
| 失败 | 保留错误分类和出错上下文。失去所需确认时不提交结果 |
| 生命周期 | 调用方持有输入。跨调用保存的数据须显式复制或转移所有权 |

## 实验接口

基于 [Raft 论文图 2](https://raft.github.io/raft.pdf)的固定投票组子集。每个 Node 独占一个私有路径，投票者 id 从 1 到 voters，集群固定 3 至 7 个投票成员。role 取 0、1、2 分别表示跟随者、候选者和主节点。每条 Entry 至多 256 字节，窗口最多保留 64 条，索引从 1 开始。由调用方按顺序驱动每个副本并提供可信的同集群消息。

1. record_tick 接收调用方选定的选举超时，到期后落盘自投票并返回非零任期的 Request。将其送给其他副本的 receive，ballot 设为 true。用 record_reply 汇总 Reply，ballot 同样为 true。
2. 主节点调用 record_proposal 写入本地，尚未提交。对每个目标调用 prepare，取得单条复制或心跳请求。用 receive 和 record_reply 处理请求与确认，此时 ballot 为 false。不匹配时向前回退，重复成功确认不会增加票数。达到多数且记录属于当前任期才推进提交位置，后续复制或心跳传播决定。
3. take 按顺序取已提交记录。restore 核对文件长度、成员、CRC 和任期约束，恢复为跟随者。应用层先用 read_image 恢复映像，再重放快照之后的已提交后缀。外部副作用的幂等性由应用层负责。
4. campaign、tick、vote、tally、propose、apply_entry、acknowledge 是内存状态转换。需要持久化时使用上述 record 系列与 receive。只有存储成功后才能向对端发回复，遇到存储错误须停止该副本并检查磁盘。逻辑拒绝仍可能推进任期。文件按单写者使用原子替换，不提供多进程互斥。
5. raft_diagnostic 提供返回码说明。1 为非法输入，2 为旧任期，3 为拒绝投票，4 为前缀不符，5 为角色不符，6 为日志已满，7 为无可用提交，8 为存储失败，9 为同任期冲突或已提交前缀冲突。

未实现网络传输、自动心跳、投票组变更和 etcd 线协议。两种验证的范围分别见[输入枚举](verification/README.md)和[协议交错](protocol/README.md)。

## 应用快照与压实

count、committed、applied、next、matched 和消息中的索引均为绝对位置，最大日志位置为 9223372036854775806。base 是快照覆盖的末位置。log[0] 保留该位置的任期，未压实的条目按 log[index - base] 访问。

- 应用执行 take 后自行构造对应的完整状态。checkpoint(path, node, index, image) 仅接受 index 等于 applied 且大于 base 的映像，最大 64 MiB。它保留后缀，将边界、映像、日志和任期投票状态一起原子替换。compact 只修改内存且限 16 KiB。窗口满时须先应用已提交日志和压实，不能丢弃未提交记录腾出空间。
- prepare 返回 10 表示跟随者需要快照。主节点调用 snapshot_packet 生成 KRS1 消息，接收方用 receive_snapshot 落盘，发送方用 record_reply 处理确认。拒绝损坏消息、错误成员、过期任期和与已提交前缀冲突的边界。落后于本地快照的消息返回 10。边界任期匹配时保留后缀，不匹配时只能替换尚未提交的后缀。install 仅用于内存转换。
- 恢复 KRF1 时 base 为 0。首次压实后持久化格式为带 CRC 的 KRF2，恢复时 applied 从 base 开始。安装后若 base 改变，调用方须先用 read_image 读取映像并替换应用状态，再消费后续条目。重复安装不会回退已应用位置。

输入映像由应用层保证与执行结果相符。CRC 用于检测传输和存储损坏。未实现身份认证、自动压实或跨文件原子提交。

## 大快照与断点续传

checkpoint 对不超过 16 KiB 的映像仍写入 KRF2。更大映像先原子写入同目录的 .snapshot-索引-校验值 文件，核验后再原子替换 KRF3 元数据。restore 会核对外部文件，缺失或损坏则拒绝恢复。read_image 对内嵌和外部映像返回相同形式的副本。切换到新边界后尝试清理旧文件。若写入中断，未被引用的文件可能残留。保管和迁移节点目录时必须包含其引用文件。

1. 主节点用 snapshot_packet(path, node, out) 生成不可变的 KRS1 消息。make_chunk(packet, offset, limit, frame) 使用映像字节偏移，每次最多 65536 字节。空映像从偏移 0 生成一个空块。
2. 每次传输独占一个 Transfer。accept_chunk 验证帧 CRC、身份和连续区间。完全相同的重复片段幂等，缺口返回 4，冲突或部分重叠返回 9，错误帧或最终校验失败返回 1。失败保持已接受前缀。下一偏移为 data.len。
3. save_transfer 与 resume_transfer 使用独立的私有临时路径保存和恢复进度。调用方负责清理该文件。切换快照前调用 reset_transfer。块确认只代表暂存进度，不能作为 Raft 日志确认。
4. finish_transfer 在数据完整时复核报文、任期和提交边界，再执行持久化安装。成功后才向主节点发送 Reply。主节点应另行维持正常心跳。过期传输不能替代选举或心跳。

当前发送端和接收端都需要在内存中容纳完整映像，分块仅限制单帧大小。使用可信来源，不防恶意伪造或 CRC 碰撞。操作系统断电和跨文件事务不在保证范围内。

### 非投票学习者

调用方用 new_learner(id, voters, out) 初始化新副本，ID 大于 voters 且不超过 7。学习者接受投票者发送的日志与快照，不能参选、投票或充当主节点。KRS1 仍只带投票组大小。

在各投票者上用 record_learner(path, node, id, true) 持久化本地复制目标。change_learner 仅修改内存。目标集合需由调用方分发，尚无集群配置日志。主节点从索引 1 开始复制，prepare 返回 10 时先发快照。学习者确认可推进自己的 matched，但不参与多数判定。caught_up 仅说明该主节点在当前任期已有已提交记录、无待提交后缀且学习者确认到日志末尾，不代表应用已执行或允许直接修改 voters。

用 record_learner(path, node, id, false) 移除复制目标并永久停用本地 ID。调用方负责停止对应进程和向所有副本同步停用信息。恢复后仍拒绝已停用 ID 的确认和重新注册。KRF1 至 KRF3 的第 5、14 字节（从 0 开始）低三位为投票者数量和已投票 ID，高位分别保存学习者和停用位图，位号为 ID 减一。原有无学习者文件保持兼容。旧程序不能读取带非零位图的文件。
