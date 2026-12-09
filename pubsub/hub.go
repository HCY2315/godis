/*
 * pubsub 包：Redis 的发布订阅（Pub/Sub）。
 *
 * 模型：频道(channel) 是全局的，不区分数据库；发布者不需要知道订阅者是谁，
 * 只管往频道发消息，由 Hub 负责把消息推给该频道的所有订阅者。
 *
 * 两个方向的动作：
 *   - 订阅端：SUBSCRIBE/UNSUBSCRIBE 修改「频道 -> 订阅者」关系；
 *   - 发布端：PUBLISH 按频道查表，遍历订阅者逐个写消息。
 *
 * 与普通命令最大的不同：PUBLISH 的响应不是回给「发命令的客户端」，
 * 而是由服务端主动推送给「其它连接」，所以它绕过了 Handle 的批处理循环，
 * 必须自己负责 Flush（见 pubsub.go 的 Publish）。
 *
 * 命名说明：
 *   Hub        —— 中枢，持有全局订阅关系表；
 *   subs       —— channel -> 订阅者链表（*list.LinkedList）；
 *   subsLocker —— 按频道加锁的锁表，避免不同频道互相阻塞。
 */
package pubsub

import (
	"github.com/hdt3213/godis/datastruct/dict"
	"github.com/hdt3213/godis/datastruct/lock"
)

// Hub —— 命名含义：发布订阅中枢（每个 Server 一个全局单例，挂在 database.Server 上）。
//
// 为什么放在 Server 而不是每个 DB：Redis 的频道是跨库全局的，
// 在 db0 发布的消息，db1 的订阅者同样能收到。
type Hub struct {
	// subs —— 订阅关系表：频道名 -> *list.LinkedList（元素为 redis.Connection）。
	// 用并发字典是因为订阅/发布/断线清理来自不同协程。
	// 用链表存订阅者是因为要频繁增删（O(1) 追加/删除），且需要去重。
	subs dict.Dict
	// subsLocker —— 按频道加锁：同一频道的「订阅/退订/发布」互斥，
	// 不同频道互不影响。多频道操作时 Locks() 内部会去重+排序，防止死锁。
	subsLocker *lock.Locks
}

// MakeHub 创建一个空的发布订阅中枢。
//
// 分片参数说明（都会经过 computeCapacity 规整为 2 的幂）：
//   - subs 用 4：并发字典最小会被抬到 16 个分片，对「频道数量有限」的场景足够；
//   - subsLocker 用 16：16 把频道锁，频道再多也只是 hash 到某个分片上，
//     锁的粒度是「分片」而不是「单个频道」，用于降低锁表本身的内存开销。
func MakeHub() *Hub {
	return &Hub{
		subs:       dict.MakeConcurrent(4),
		subsLocker: lock.Make(16),
	}
}
