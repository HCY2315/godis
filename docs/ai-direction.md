# Godis 的 AI 方向

> 这里讨论两件事：
> 1. **AI-native 能力**：把 Godis 做成「AI 应用的内存底座」；
> 2. **AI-assisted 研发**：用 AI 加速 Godis 自身的正确性与性能工程。
>
> 原则：AI 能力必须是**可选、可降级、不阻塞命令主路径**的。任何在 event-loop 里
> 调外部模型/网络的方案都直接否决。

---

## 1. 为什么 Godis 适合做 AI 底座

| 现有能力 | 对 AI 场景的价值 |
|---|---|
| 分片字典 + 键级锁 | 多核并行，向量检索与普通 KV 可共存 |
| TTL / maxmemory | 会话记忆、语义缓存天然需要过期与淘汰 |
| AOF + RDB | 记忆持久化、重启恢复 |
| 集群 + slot | 向量集合按 key 水平扩展 |
| Pub/Sub | 流式 token / 事件通知 |
| 可切换网络层 | 高连接数场景可用 gnet |

缺的是**向量类型**与**面向 Agent 的接口**，而不是存储引擎本身。

---

## 2. 能力路线图

### P0：向量集合（Vector Set）

目标：不引入外部向量库，Godis 自己提供近似最近邻检索。

```text
VADD key element <dim> <f1 f2 ...> [META json]   # 写入/更新向量
VREM key element                                  # 删除
VSEARCH key <dim> <q1 q2 ...> KNN <k> [FILTER field value] [EF <n>]
VINFO key                                         # 维度、数量、索引类型
```

设计要点：

- **索引**：先 Flat（暴力精确）保证正确性，再上 HNSW（`M=16, efConstruction=200`）；
- **存储**：向量 `[]float32` 与 metadata 放同一 value，走现有 dict 分片；
- **持久化**：复用 AOF 命令重放；RDB 增加自定义类型（需扩展 rdb 解析层）；
- **集群**：按 key 落 slot，单 key 内索引本地构建，跨 key 检索由客户端 fan-out；
- **距离**：默认 cosine，支持 L2 / IP；
- **降级**：维度不一致、NaN、超长向量一律拒绝，避免污染索引。

验收：10 万条 768 维向量，Top-10 召回率 ≥ 0.95（对比 Flat），P99 < 10ms。

### P1：语义缓存（Semantic Cache）

```text
SCACHE SET <namespace> <prompt-hash> <embedding> <answer> TTL <s>
SCACHE GET <namespace> <embedding> <threshold>
```

- 只做「近似命中」，返回相似度与答案，是否采用由客户端决定；
- 默认关闭，误命中风险由业务通过 `threshold` 控制；
- 适合 RAG/客服问答，不适合强一致业务。

### P2：Agent Memory / MCP Server

把 Godis 包装成 LLM Agent 的记忆后端，并提供 **MCP（Model Context Protocol）** 工具：

| 工具 | 行为 |
|---|---|
| `memory.put` | 写会话记忆，带 TTL 与标签 |
| `memory.get` | 按 key 精确读取 |
| `memory.search` | 向量 + 标签混合检索 |
| `memory.forget` | 删除/过期 |

实现上 MCP Server 是**独立进程**，通过 RESP 连 Godis，不侵入存储引擎；
这样模型调用、鉴权、限流都在 Godis 之外，故障不影响缓存主路径。

### P3：自然语言 → 命令（NL2Command）

- LLM 只负责生成候选命令，**服务端负责校验**：命令白名单、只读模式、参数长度、key 前缀；
- 写命令必须二次确认或走审批；
- 全程记录「自然语言 → 命令 → 结果」审计日志；
- 绝不把 LLM 放进 `Exec` 同步路径。

### P4：AI 运维 Copilot

- 输入：慢日志、`INFO`、Prometheus 指标、迁移任务；
- 输出：根因假设 + 可执行建议（如「某 slot 迁移未完成」「AOF fsync 延迟高」）；
- 先做**规则引擎**，LLM 只做解释层，避免幻觉直接触发运维动作；
- 任何自动变更（rebalance、驱逐）都要人工确认。

---

## 3. AI-assisted 研发（用 AI 开发 Godis）

这部分投入小、见效快，建议先做：

1. **差分测试**：同一组随机命令分别打到 Godis 与真实 Redis，比对回复/最终状态；
   AI 负责生成边界用例（空值、负 TTL、超大 key、并发过期）。
2. **协议 fuzz**：随机 RESP 字节流，验证解析器不 panic、不越界、不卡死；
   `ParseCommands` 的「半条命令」就是典型 fuzz 目标。
3. **性能回归机器人**：每次 PR 跑固定 workload，AI 对比 p99 与 syscall 占比，
   自动标出「变慢的提交」。
4. **代码审查**：让 AI 专门找锁顺序、goroutine 泄漏、channel 阻塞、错误吞掉四类问题。
5. **文档同步**：从代码生成架构图/命令表，减少文档与实现漂移。

> 注意：AI 生成的测试与补丁必须经过 CI 与人工复核，不能直接合并。

---

## 4. 不做什么

- 不在命令执行路径同步调用 embedding API；
- 不在 event-loop 内做向量索引重建（放到后台 goroutine，双缓冲切换）；
- 不把「语义命中」当成强一致读；
- 不为 AI 功能破坏 RESP 兼容性——新命令走独立前缀，老客户端无感。

---

## 5. 建议排期

| 阶段 | 内容 | 预估 |
|---|---|---|
| 1 | `VADD/VSEARCH` Flat 版 + 测试 + 文档 | 1–2 周 |
| 2 | HNSW 索引 + 持久化 + 集群验证 | 2–3 周 |
| 3 | MCP Server + Agent Memory 示例 | 1 周 |
| 4 | 语义缓存 + 命中率/误命中指标 | 1 周 |
| 5 | AI 运维 Copilot（规则 + LLM 解释） | 2 周 |

先做 1，能最快验证「Godis 作为 AI 底座」的假设；如果 Flat 版的延迟/内存不可接受，
再决定是否投入 HNSW，而不是一开始就上复杂索引。
