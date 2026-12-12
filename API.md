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

基于 [Raft 论文图 2](https://raft.github.io/raft.pdf)的固定成员子集。每个 Node 独占一个私有路径，id 从 1 到 voters，集群固定 3 至 7 个投票成员。role 取 0、1、2 分别表示跟随者、候选者和主节点。每条 Entry 至多 256 字节，最多 64 条，索引从 1 开始。由调用方按顺序驱动每个副本并提供可信的同集群消息。

1. record_tick 接收调用方选定的选举超时，到期后落盘自投票并返回非零任期的 Request。将其送给其他副本的 receive，ballot 设为 true。用 record_reply 汇总 Reply，ballot 同样为 true。
2. 主节点调用 record_proposal 写入本地，尚未提交。对每个目标调用 prepare，取得单条复制或心跳请求。用 receive 和 record_reply 处理请求与确认，此时 ballot 为 false。不匹配时向前回退，重复成功确认不会增加票数。达到多数且记录属于当前任期才推进提交位置，后续复制或心跳传播决定。
3. take 按顺序取已提交记录。restore 核对文件长度、成员、CRC 和任期约束，恢复为跟随者。应用层从空状态重放已提交前缀。外部副作用的幂等性由应用层负责。
4. campaign、tick、vote、tally、propose、apply_entry、acknowledge 是内存状态转换。需要持久化时使用上述 record 系列与 receive。只有存储成功后才能向对端发回复，遇到存储错误须停止该副本并检查磁盘。逻辑拒绝仍可能推进任期。文件按单写者使用原子替换，不提供多进程互斥。
5. raft_diagnostic 提供返回码说明。1 为非法输入，2 为旧任期，3 为拒绝投票，4 为前缀不符，5 为角色不符，6 为日志已满，7 为无可用提交，8 为存储失败，9 为同任期冲突或已提交前缀冲突。

未实现网络传输、自动心跳、快照压实、成员变更和 etcd 线协议。两种验证的范围分别见[输入枚举](verification/README.md)和[协议交错](protocol/README.md)。
