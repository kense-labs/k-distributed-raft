# k-distributed-raft

K0788 · 复制日志状态机 · **实验性实现** · [MIT](LICENSE) · [生态目录](https://github.com/kense-labs/kense/tree/main/ecosystem)

纯 K 固定 3 至 7 成员的 Raft 复制日志状态机，逻辑时钟、持久化投票、单条复制、冲突回退、当前任期多数提交、按序应用与 CRC 文件恢复。每副本单写者，保留窗口 64 条、每条 256 字节，支持 16 KiB 应用快照、前缀压实、快照安装与后缀恢复。要求可信消息和独立私有路径。未覆盖自动调度、网络传输、分块快照和映像内容正确性、成员变更、磁盘断电、完整 etcd 或活性。

## 使用与验证

在消费项目运行 `k add kense-labs/k-distributed-raft` 和 `k lock`，然后在源码中使用 `import distributed_raft;`。

[实现](distributed_raft.k) · [端到端示例](tests/e2e.k) · [验证记录与反例](verification/README.md)

~~~sh
k install --locked --offline
k test --locked --offline
k verify
k build --locked --offline
~~~

248 项成员确认组合检查 3 至 7 人各自多数、旧任期与重复确认，288 项跟随者检查三种提交位置、三个任期、四种对端提交位置与八种请求，108 项投票检查三名候选者、三个任期、三种日志位置与四种已有票。另有三副本端到端与 protocol/Agreement.tla 的两组有限交错。未证明任意历史或源码对抽象模型的精化。保留原 644 项。新增 432 项快照安装检查，覆盖四个边界、三种提交、两种应用进度、三个任期、两种边界任期来源与三种报文条件。另有 120 项压实检查，枚举四个应用位置、五个请求位置、三个基址及两种映像长度。两组 TLC 边界从 643、644 增至 1195、1196。旧协议交错模型没有覆盖快照。

[设计](DESIGN.md)、[接口草案](API.md)和[验收规划](ACCEPTANCE.md)保留立项时的约定。已验证边界以当前证据为准。
