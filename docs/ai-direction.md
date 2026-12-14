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

### P0：向量集合（Vector Set）—— 已落地（Flat + HNSW）

目标：不引入外部向量库，Godis 自己提供近似最近邻检索。

```text
VADD key element <v1,v2,...> [META <json>]        # 写入/覆盖一个元素
VADDM key dim e1 v1 meta1 e2 v2 meta2 ...         # 批量装载（AOF/RDB/迁移用）
VREM key element [element ...]                    # 删除
VSEARCH key <q1,q2,...> KNN <k> [EF <n>] \
        [FILTER <field> <value>] [WITHSCORES]     # 余弦 Top-k
VINFO key                                         # dim/count/index/metric
```

`VSEARCH` 默认返回元素名数组；加 `WITHSCORES` 返回 `element, score` 扁平数组，
分数为余弦相似度（越大越相似）。

实现位置：

| 部分 | 文件 |
|---|---|
| 数据结构 / Flat 并行检索 | `datastruct/vectorset/vectorset.go` |
| HNSW 索引 | `datastruct/vectorset/hnsw.go` |
| 命令解析与校验 | `database/vector.go` |
| AOF 重写 / 集群迁移 | `aof/marshal.go`（`VADDM`） |
| RDB 编解码 | `aof/rdb.go`、`database/persistence.go`（magic string） |
| 集群路由 | `cluster/commands/default.go` |
| 测试 | `datastruct/vectorset/*_test.go`、`database/vector_test.go`、`tests/e2e` |

检索策略：

- 元素数 < 2000：Flat 精确检索，小集合延迟更低；
- 元素数 ≥ `vector-hnsw-threshold`（默认 2000）：HNSW（M=16、efConstruction=32、efSearch=96）；
  高并发下 Flat 每次查询会起最多 16 个 worker，容易超卖 CPU，所以阈值取 2000。
- 图从第一个元素起增量维护，越过 2000 阈值时不会出现一次性构图停顿；
- 删除是惰性墓碑，墓碑过多时重建；图不持久化，加载时按元素重建。

实测（i7-12700H，Top-10）：

| 规模 | Flat | HNSW（ef=96） |
|---|---:|---:|
| 1 万 × 128 维 | ~0.40 ms | ~0.80 ms |
| 1 万 × 768 维 | ~1.5 ms | ~2.6 ms |
| 5 万 × 128 维 | ~1.5 ms | ~0.83 ms |
| 5 万 × 768 维 | ~8.8–10.2 ms | ~3.4–4.1 ms |
| 10 万 × 768 维 | ~15.5–19.7 ms | ~2.2–4.1 ms |

召回率：随机数据 `recall@10 = 0.996`（3000 × 48 维）、`0.980`（2500 × 128 维）。

边界（P0 已知限制）：

- HNSW 是近似检索，召回率与数据分布有关；对召回极其敏感的场景应调大
  `efSearch` 或继续使用 Flat；
- `FILTER` 在 HNSW 路径是「先取候选、再过滤」，高选择性过滤可能返回不足 k 条；
- 只支持 cosine，L2/IP 尚未实现；
- 惰性删除会让图里保留已删节点，墓碑超过 `4*live+4096` 才重建，
  大量删除时内存不会立即下降；重建是同步的，超大集合可能有一次较长停顿；
- RDB 里向量集合是带 magic 的 string，Redis 原生工具读出来是字符串（非向量）；
- AOF 重写/RDB 把整个集合编码成一条 `VADDM`/一个 string，超大集合会产生大命令；
- 构图参数目前是固定常量，尚未按数据规模自适应；
- 构图成本摊到每次 `VADD`：768 维单条约 1–3ms（同一 key 串行），
  批量导入建议按 `{hashtag}` 拆到多个 key/节点并行，或等后续做批量构图。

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
| 1 | `VADD/VSEARCH` Flat 版 + 测试 + 文档 | ✅ 已完成 |
| 2 | HNSW 索引 + 持久化 + 集群验证 | 2–3 周 |
| 3 | MCP Server + Agent Memory 示例 | 1 周 |
| 4 | 语义缓存 + 命中率/误命中指标 | 1 周 |
| 5 | AI 运维 Copilot（规则 + LLM 解释） | 2 周 |

先做 1，能最快验证「Godis 作为 AI 底座」的假设；Flat 版已经证明
万级向量检索可以做到毫秒级。下一步是否投入 HNSW，取决于目标集合规模：
10 万以内 Flat 仍可用，百万级必须上 HNSW。
