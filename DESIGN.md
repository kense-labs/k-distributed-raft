# 复制日志状态机设计

## 责任范围

在分布式协调场景中处理节点事件与逻辑时钟，仅负责复制日志状态机，向调用方交付副本状态及决议。同领域的其他功能保持独立，见[职责分工](https://github.com/kense-labs/kense/tree/main/ecosystem/tracks/distributed.md)。

## 技术路径

- 建议采用独立设计。先核对 tasks,net 已提供的能力，记录可以直接复用的接口和缺口。
- 依赖评审建议为「[k-time-clock](https://github.com/kense-labs/k-time-clock)」。这些引用只用于设计评审，不代表运行时依赖。
- 调用 `apply_entry` 时的约束为「失去所需确认时不提交结果」。资源的归属、失败后的状态和释放时机须写入实现说明。

## 首版完成条件

提交最小调用示例，独立运行[验收用例](ACCEPTANCE.md)，记录 K 编译器版本、平台和失败输出。完成后在主仓库更新成熟度。
