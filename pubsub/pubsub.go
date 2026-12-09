// pubsub.go：SUBSCRIBE / UNSUBSCRIBE / PUBLISH 的具体实现。
//
// 与普通命令不同，这里的响应大量是「服务端主动推送」的 RESP 数组帧：
//
//	订阅确认：*3  ["subscribe",   channel, 当前订阅数]
//	退订确认：*3  ["unsubscribe", channel, 当前订阅数]
//	消息推送：*3  ["message",     channel, payload]
//
// 所以本文件会直接手工拼接 RESP 字节，而不是走 protocol 的 Reply 类型。
package pubsub

import (
	"github.com/hdt3213/godis/datastruct/list"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/protocol"
	"strconv"
)

var (
	// _subscribe / _unsubscribe —— 推送给客户端时，帧里第一个元素的「类型名」。
	_subscribe   = "subscribe"
	_unsubscribe = "unsubscribe"
	// messageBytes —— 消息推送帧的第一个元素："message"（预先转成 []byte 避免每次分配）。
	messageBytes = []byte("message")
	// unSubscribeNothing —— 特殊帧：客户端没有任何订阅时执行「不带参数的 UNSUBSCRIBE」，
	// 需要回一个「退订了空频道」的确认，Redis 用 (nil, 0) 表示。
	// 注意：这里的 "$-1" 后面只有 "\n" 而缺少 "\r"（标准 RESP 应为 "$-1\r\n"），
	// 属于既有实现的小瑕疵；主流客户端能容忍，但严格解析器可能报错。
	unSubscribeNothing = []byte("*3\r\n$11\r\nunsubscribe\r\n$-1\n:0\r\n")
)

// makeMsg 构造「订阅/退订确认」帧：*3 [type, channel, 当前订阅数]。
//
// 手写 RESP 的原因：这类帧是服务端主动推送，不属于某条命令的回复，
// 直接用 Reply 类型反而不方便。
// 帧格式（每个元素都是 bulk string，最后一个是整数）：
//
//	*3\r\n$<len(t)>\r\n<t>\r\n$<len(channel)>\r\n<channel>\r\n:<code>\r\n
func makeMsg(t string, channel string, code int64) []byte {
	return []byte("*3\r\n$" + strconv.FormatInt(int64(len(t)), 10) + protocol.CRLF + t + protocol.CRLF +
		"$" + strconv.FormatInt(int64(len(channel)), 10) + protocol.CRLF + channel + protocol.CRLF +
		":" + strconv.FormatInt(code, 10) + protocol.CRLF)
}

/*
 * subscribe0 —— 完成一次「把 client 加入 channel」的实际动作（内部函数）。
 *
 * 调用方必须已持有该频道的锁（hub.subsLocker）。
 *
 * 它同时更新两处状态，缺一不可：
 *   1) client.Subscribe(channel)：在连接自己身上记录订阅关系，
 *      供断线时 UnsubscribeAll 知道该退哪些频道；
 *   2) hub.subs：在全局表里登记，供 PUBLISH 时找到订阅者。
 *
 * 返回值 isNewSubscribed：
 *   - true  —— 本次是新增订阅（调用方应回一条 subscribe 确认帧）；
 *   - false —— 该连接已经订阅过此频道（重复 SUBSCRIBE 不重复登记、不重复回帧）。
 */
func subscribe0(hub *Hub, channel string, client redis.Connection) bool {
	client.Subscribe(channel)

	// add into hub.subs
	raw, ok := hub.subs.Get(channel)
	var subscribers *list.LinkedList
	if ok {
		// 频道已存在：取出订阅者链表
		subscribers, _ = raw.(*list.LinkedList)
	} else {
		// 频道首次被订阅：新建链表并登记
		subscribers = list.Make()
		hub.subs.Put(channel, subscribers)
	}
	// 去重：同一连接重复订阅同一频道时不再加入
	if subscribers.Contains(func(a interface{}) bool {
		return a == client
	}) {
		return false
	}
	subscribers.Add(client)
	return true
}

/*
 * unsubscribe0 —— 完成一次「把 client 从 channel 移除」的实际动作（内部函数）。
 *
 * 调用方必须已持有该频道的锁（hub.subsLocker）。
 *
 * 同样维护两处状态：
 *   1) client.UnSubscribe(channel)：清掉连接自身的订阅记录；
 *   2) hub.subs：从链表移除该 client；若频道已无订阅者，删除整个频道条目，
 *      避免 Hub 里堆积大量空链表（否则频道数只增不减，内存泄漏）。
 *
 * 返回值 isActuallyUnsubscribed：
 *   - true  —— 本次确实退订了一个存在的频道（调用方应回一条 unsubscribe 确认帧）；
 *   - false —— 该频道本来就不在 hub 里（例如从未被订阅），无需回帧。
 */
func unsubscribe0(hub *Hub, channel string, client redis.Connection) bool {
	client.UnSubscribe(channel)

	// remove from hub.subs
	raw, ok := hub.subs.Get(channel)
	if ok {
		subscribers, _ := raw.(*list.LinkedList)
		// 用 Equals 比较：client 可能是接入了包装的连接对象，不能只比指针
		subscribers.RemoveAllByVal(func(a interface{}) bool {
			return utils.Equals(a, client)
		})

		if subscribers.Len() == 0 {
			// 频道已空：删除条目，防止空链表长期占用
			hub.subs.Remove(channel)
		}
		return true
	}
	return false
}

// Subscribe 处理 SUBSCRIBE 命令：把当前连接加入一个或多个频道。
//
// 注意：
//   - 一次可以订阅多个频道，先对所有频道「去重+排序」加锁，避免与另一个
//     同时订阅这些频道的客户端互相等待造成死锁；
//   - 每成功订阅一个频道就推送一条确认帧，帧里的第三个元素是
//     「订阅成功后该连接的总订阅数」（Redis 的语义）；
//   - 返回 NoReply：因为真正的响应已经由上面的推送发出去了，
//     不能让 Handle 再补一条普通回复。
func Subscribe(hub *Hub, c redis.Connection, args [][]byte) redis.Reply {
	channels := make([]string, len(args))
	for i, b := range args {
		channels[i] = string(b)
	}

	hub.subsLocker.Locks(channels...)
	defer hub.subsLocker.UnLocks(channels...)

	for _, channel := range channels {
		if subscribe0(hub, channel, c) {
			_, _ = c.Write(makeMsg(_subscribe, channel, int64(c.SubsCount())))
		}
	}
	return &protocol.NoReply{}
}

// UnsubscribeAll 把连接从它订阅的所有频道中移除。
//
// 调用时机：连接关闭时（database.Server.AfterClientClose），
// 防止「已断开的连接」还留在 Hub 的订阅者链表里 —— 否则后续 PUBLISH
// 会往死连接写消息，既浪费也会报错。
//
// 频道列表来自连接自己的记录（c.GetChannels()），所以必须保证
// 这行清理发生在连接状态被重置之前。
func UnsubscribeAll(hub *Hub, c redis.Connection) {
	channels := c.GetChannels()

	hub.subsLocker.Locks(channels...)
	defer hub.subsLocker.UnLocks(channels...)

	for _, channel := range channels {
		unsubscribe0(hub, channel, c)
	}

}

// UnSubscribe 处理 UNSUBSCRIBE 命令。
//
// 两种用法：
//   - UNSUBSCRIBE ch1 ch2 ... —— 退订指定频道；
//   - UNSUBSCRIBE（不带参数） —— 退订该连接订阅的所有频道。
//
// 若连接当前没有任何订阅（channels 为空），Redis 会回一个
// 「退订了 nil 频道」的确认帧（unSubscribeNothing），而不是什么也不回，
// 以便客户端据此更新本地订阅集合。
func UnSubscribe(db *Hub, c redis.Connection, args [][]byte) redis.Reply {
	var channels []string
	if len(args) > 0 {
		channels = make([]string, len(args))
		for i, b := range args {
			channels[i] = string(b)
		}
	} else {
		// 不带参数：退订全部
		channels = c.GetChannels()
	}

	db.subsLocker.Locks(channels...)
	defer db.subsLocker.UnLocks(channels...)

	if len(channels) == 0 {
		// 没有订阅任何频道：回 (nil, 0) 的退订确认，告知客户端当前订阅数为 0
		_, _ = c.Write(unSubscribeNothing)
		return &protocol.NoReply{}
	}

	for _, channel := range channels {
		if unsubscribe0(db, channel, c) {
			_, _ = c.Write(makeMsg(_unsubscribe, channel, int64(c.SubsCount())))
		}
	}
	return &protocol.NoReply{}
}

// Publish 处理 PUBLISH 命令：把消息推给该频道的所有订阅者。
//
// 返回：一个整数回复，表示「消息送达的订阅者数量」（Redis 的语义）。
//
// 实现要点：
//   - 只锁这个频道（不是全局锁），所以不同频道的发布互不阻塞；
//   - 在锁内遍历订阅者链表并逐个写消息，保证「遍历期间订阅关系不被并发修改」；
//   - 每个订阅者收到的是 *3 ["message", channel, payload] 帧；
//   - 必须立即 Flush：因为发布是服务端主动推送，不经过 Handle 的批处理循环，
//     输出缓冲里攒着的消息若不主动刷出，客户端会一直收不到；
//   - 已知限制：写操作在频道锁内同步进行，某个慢消费者（或半开连接）会拖慢
//     本次发布，甚至阻塞同一频道的其它发布者。生产环境若需要抗慢消费者，
//     应改为「每连接写队列 + 丢弃策略」。
func Publish(hub *Hub, args [][]byte) redis.Reply {
	if len(args) != 2 {
		return &protocol.ArgNumErrReply{Cmd: "publish"}
	}
	channel := string(args[0])
	message := args[1]

	hub.subsLocker.Lock(channel)
	defer hub.subsLocker.UnLock(channel)

	raw, ok := hub.subs.Get(channel)
	if !ok {
		// 频道无人订阅：返回 0，不算错误
		return protocol.MakeIntReply(0)
	}
	subscribers, _ := raw.(*list.LinkedList)
	subscribers.ForEach(func(i int, c interface{}) bool {
		client, _ := c.(redis.Connection)
		replyArgs := make([][]byte, 3)
		replyArgs[0] = messageBytes
		replyArgs[1] = []byte(channel)
		replyArgs[2] = message
		_, _ = client.Write(protocol.MakeMultiBulkReply(replyArgs).ToBytes())
		// 发布订阅是「服务端主动推送」，不在 Handle 的批处理循环里，
		// 因此必须立即 flush，否则消息会滞留在输出缓冲中。
		if flusher, ok := client.(interface{ Flush() error }); ok {
			_ = flusher.Flush()
		}
		return true
	})
	return protocol.MakeIntReply(int64(subscribers.Len()))
}
