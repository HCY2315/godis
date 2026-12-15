package e2e

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func crc16Slot(key string) uint16 {
	// Redis hash tag
	if i := strings.IndexByte(key, '{'); i >= 0 {
		if j := strings.IndexByte(key[i+1:], '}'); j > 0 {
			key = key[i+1 : i+1+j]
		}
	}
	var crc uint16
	for i := 0; i < len(key); i++ {
		crc ^= uint16(key[i]) << 8
		for b := 0; b < 8; b++ {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc % 16384
}

type rawConn struct {
	conn net.Conn
	br   *bufio.Reader
}

func dialRaw(t *testing.T, addr string) *rawConn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &rawConn{conn: conn, br: bufio.NewReader(conn)}
}

func (rc *rawConn) do(t *testing.T, args ...string) string {
	t.Helper()
	var sb strings.Builder
	fmt.Fprintf(&sb, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&sb, "$%d\r\n%s\r\n", len(a), a)
	}
	if _, err := rc.conn.Write([]byte(sb.String())); err != nil {
		t.Fatalf("write: %v", err)
	}
	line, err := rc.br.ReadString('\n')
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return strings.TrimSuffix(line, "\r\n")
}

func newClusterClient(t *testing.T, nodes []*node) *redis.ClusterClient {
	t.Helper()
	cli := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        []string{nodes[0].addr},
		DialTimeout:  3 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		MaxRetries:   3,
		MaxRedirects: 10,
	})
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// slotOwner 解析 CLUSTER NODES，找到 slot 的 owner 地址。
func slotOwner(t *testing.T, cli *redis.ClusterClient, slot uint16) string {
	t.Helper()
	text, err := cli.ClusterNodes(context.Background()).Result()
	if err != nil {
		t.Fatalf("cluster nodes: %v", err)
	}
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 9 {
			continue
		}
		addr := strings.Split(fields[1], "@")[0]
		idx := -1
		for i, f := range fields {
			if f == "connected" {
				idx = i
				break
			}
		}
		if idx < 0 {
			continue
		}
		for _, seg := range fields[idx+1:] {
			if strings.Contains(seg, "-") {
				parts := strings.SplitN(seg, "-", 2)
				var a, b int
				fmt.Sscanf(parts[0], "%d", &a)
				fmt.Sscanf(parts[1], "%d", &b)
				if int(slot) >= a && int(slot) <= b {
					return addr
				}
			} else {
				var a int
				if _, err := fmt.Sscanf(seg, "%d", &a); err == nil && a == int(slot) {
					return addr
				}
			}
		}
	}
	t.Fatalf("owner of slot %d not found", slot)
	return ""
}

func pickNonOwnerNode(t *testing.T, cli *redis.ClusterClient, nodes []*node, key string) *node {
	t.Helper()
	owner := slotOwner(t, cli, crc16Slot(key))
	for _, n := range nodes {
		if n.addr != owner {
			return n
		}
	}
	t.Fatalf("no non-owner node for %s (owner=%s)", key, owner)
	return nil
}

func TestStandaloneTransaction(t *testing.T) {
	n := startStandalone(t)
	ctx := context.Background()
	cli := redis.NewClient(&redis.Options{Addr: n.addr, DialTimeout: 2 * time.Second})
	defer cli.Close()

	// TxPipeline 原子提交
	pipe := cli.TxPipeline()
	pipe.Set(ctx, "tx:s:a", "1", 0)
	pipe.Set(ctx, "tx:s:b", "2", 0)
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("tx pipeline: %v", err)
	}
	if v, err := cli.Get(ctx, "tx:s:b").Result(); err != nil || v != "2" {
		t.Fatalf("get b: %q %v", v, err)
	}

	// 运行时错误回滚此前成功的命令（Godis 语义）
	pipe = cli.TxPipeline()
	pipe.Set(ctx, "tx:s:rb", "v", 0)
	pipe.RPush(ctx, "tx:s:rb", "x")
	if _, err := pipe.Exec(ctx); err == nil {
		t.Fatal("expected WRONGTYPE/EXECABORT")
	}
	if _, err := cli.Get(ctx, "tx:s:rb").Result(); err != redis.Nil {
		t.Fatalf("rollback failed: %v", err)
	}

	// WATCH 失效：EXEC 返回 null multi bulk，go-redis 映射为 TxFailedErr
	writer := redis.NewClient(&redis.Options{Addr: n.addr, DialTimeout: 2 * time.Second})
	defer writer.Close()
	err := cli.Watch(ctx, func(tx *redis.Tx) error {
		if err := writer.Set(ctx, "tx:s:watch", "changed", 0).Err(); err != nil {
			return err
		}
		_, err := tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
			p.Set(ctx, "tx:s:watch_out", "nope", 0)
			return nil
		})
		return err
	}, "tx:s:watch")
	if err != redis.TxFailedErr {
		t.Fatalf("expected TxFailedErr, got %v", err)
	}
	if _, err := cli.Get(ctx, "tx:s:watch_out").Result(); err != redis.Nil {
		t.Fatalf("watch abort should not write: %v", err)
	}
}

// TestClusterTransaction 覆盖集群同 slot 事务、跨 slot 拒绝、事务回滚与 WATCH。
// 同时跑代理模式与直连模式。
func TestClusterTransaction(t *testing.T) {
	for _, redirect := range []string{"yes", "no"} {
		t.Run("redirect="+redirect, func(t *testing.T) {
			nodes := startClusterWithRedirect(t, 3, redirect)
			ctx := context.Background()
			cli := newClusterClient(t, nodes)
			id := time.Now().UnixNano()

			// 1) 同 slot TxPipeline（{hashtag} 保证同 slot）
			k1 := fmt.Sprintf("{tx:%d}:a", id)
			k2 := fmt.Sprintf("{tx:%d}:b", id)
			pipe := cli.TxPipeline()
			pipe.Set(ctx, k1, "v1", 0)
			pipe.Set(ctx, k2, "v2", 0)
			if _, err := pipe.Exec(ctx); err != nil {
				t.Fatalf("cluster tx pipeline: %v", err)
			}
			if v, err := cli.Get(ctx, k1).Result(); err != nil || v != "v1" {
				t.Fatalf("get k1: %q %v", v, err)
			}
			if v, err := cli.Get(ctx, k2).Result(); err != nil || v != "v2" {
				t.Fatalf("get k2: %q %v", v, err)
			}

			// 2) 跨 slot：服务端必须返回 CROSSSLOT，且两条命令都不执行
			var ka, kb string
			for i := 0; i < 1000; i++ {
				ka = fmt.Sprintf("tx:cross:a:%d:%d", id, i)
				kb = fmt.Sprintf("tx:cross:b:%d:%d", id, i)
				if crc16Slot(ka) != crc16Slot(kb) {
					break
				}
			}
			rc := dialRaw(t, nodes[0].addr)
			if r := rc.do(t, "MULTI"); r != "+OK" {
				t.Fatalf("multi: %s", r)
			}
			if r := rc.do(t, "SET", ka, "1"); r != "+QUEUED" {
				t.Fatalf("queued set a: %s", r)
			}
			if r := rc.do(t, "SET", kb, "2"); r != "+QUEUED" {
				t.Fatalf("queued set b: %s", r)
			}
			if r := rc.do(t, "EXEC"); !strings.HasPrefix(r, "-CROSSSLOT") {
				t.Fatalf("expected CROSSSLOT, got %q", r)
			}
			if err := cli.Get(ctx, ka).Err(); err != redis.Nil {
				t.Fatalf("cross-slot tx should not write ka: %v", err)
			}
			if err := cli.Get(ctx, kb).Err(); err != redis.Nil {
				t.Fatalf("cross-slot tx should not write kb: %v", err)
			}

			// 3) 事务内运行时错误回滚
			rb := fmt.Sprintf("{txrb:%d}:k", id)
			pipe = cli.TxPipeline()
			pipe.Set(ctx, rb, "v", 0)
			pipe.RPush(ctx, rb, "x") // WRONGTYPE -> 整个事务回滚
			if _, err := pipe.Exec(ctx); err == nil {
				t.Fatal("expected rollback error")
			}
			if err := cli.Get(ctx, rb).Err(); err != redis.Nil {
				t.Fatalf("rollback should remove key: %v", err)
			}

			// 4) WATCH 失效：并发写后 EXEC 返回 TxFailedErr，且事务不落数据
			wa := fmt.Sprintf("{txw:%d}:a", id)
			wb := fmt.Sprintf("{txw:%d}:b", id)
			wc := fmt.Sprintf("{txw:%d}:c", id)
			writer := newClusterClient(t, nodes)
			err := cli.Watch(ctx, func(tx *redis.Tx) error {
				if err := writer.Set(ctx, wa, "changed", 0).Err(); err != nil {
					return err
				}
				_, err := tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
					p.Set(ctx, wc, "nope", 0)
					return nil
				})
				return err
			}, wa, wb)
			if err != redis.TxFailedErr {
				t.Fatalf("expected TxFailedErr, got %v", err)
			}
			if err := cli.Get(ctx, wc).Err(); err != redis.Nil {
				t.Fatalf("watch abort should not write wc: %v", err)
			}

			// 5) WATCH 未被修改时正常提交
			wok1 := fmt.Sprintf("{txok:%d}:a", id)
			wok2 := fmt.Sprintf("{txok:%d}:b", id)
			err = cli.Watch(ctx, func(tx *redis.Tx) error {
				_, err := tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
					p.Set(ctx, wok1, "1", 0)
					p.Set(ctx, wok2, "2", 0)
					return nil
				})
				return err
			}, wok1, wok2)
			if err != nil {
				t.Fatalf("watch commit: %v", err)
			}
			if v, err := cli.Get(ctx, wok2).Result(); err != nil || v != "2" {
				t.Fatalf("get wok2: %q %v", v, err)
			}

			// 6) 代理模式：显式把事务/ WATCH 发到非 owner 入口，覆盖服务端整体转发路径。
			if redirect == "no" {
				pk1 := fmt.Sprintf("{proxy:%d}:a", id)
				pk2 := fmt.Sprintf("{proxy:%d}:b", id)
				entry := pickNonOwnerNode(t, cli, nodes, pk1)
				rcp := dialRaw(t, entry.addr)
				if r := rcp.do(t, "MULTI"); r != "+OK" {
					t.Fatalf("proxy multi: %s", r)
				}
				if r := rcp.do(t, "SET", pk1, "pv1"); r != "+QUEUED" {
					t.Fatalf("proxy queued 1: %s", r)
				}
				if r := rcp.do(t, "SET", pk2, "pv2"); r != "+QUEUED" {
					t.Fatalf("proxy queued 2: %s", r)
				}
				if r := rcp.do(t, "EXEC"); !strings.HasPrefix(r, "*") {
					t.Fatalf("proxy exec: %s", r)
				}
				// 新连接验证转发结果
				pcli := newClusterClient(t, nodes)
				if v, err := pcli.Get(ctx, pk2).Result(); err != nil || v != "pv2" {
					t.Fatalf("proxy get pk2: %q %v", v, err)
				}

				// 非 owner 入口 WATCH：远端取版本；并发写后 EXEC 必须返回 null multi bulk。
				wk1 := fmt.Sprintf("{proxyw:%d}:a", id)
				wk2 := fmt.Sprintf("{proxyw:%d}:b", id)
				wk3 := fmt.Sprintf("{proxyw:%d}:c", id)
				wEntry := pickNonOwnerNode(t, cli, nodes, wk1)
				rcw := dialRaw(t, wEntry.addr)
				if r := rcw.do(t, "WATCH", wk1, wk2); r != "+OK" {
					t.Fatalf("proxy watch: %s", r)
				}
				if err := pcli.Set(ctx, wk1, "changed", 0).Err(); err != nil {
					t.Fatalf("proxy watch writer: %v", err)
				}
				if r := rcw.do(t, "MULTI"); r != "+OK" {
					t.Fatalf("proxy watch multi: %s", r)
				}
				if r := rcw.do(t, "SET", wk3, "nope"); r != "+QUEUED" {
					t.Fatalf("proxy watch queued: %s", r)
				}
				if r := rcw.do(t, "EXEC"); r != "*-1" {
					t.Fatalf("proxy watch abort expect *-1, got %q", r)
				}
				if err := pcli.Get(ctx, wk3).Err(); err != redis.Nil {
					t.Fatalf("proxy watch abort should not write: %v", err)
				}
			}
		})
	}
}

func startStandaloneAOF(t *testing.T) *node {
	t.Helper()
	dir := t.TempDir()
	port := allocPort(t)
	conf := writeConf(t, dir, fmt.Sprintf(`
bind 127.0.0.1
port %d
dir %s
appendonly yes
appendfilename appendonly.aof
appendfsync everysec
maxclients 1000
`, port, dir))
	return startNode(t, conf, dir, port, "")
}

// verifyTxGroups 检查若干事务组在节点上要么全部 key 存在、要么全部不存在。
func verifyTxGroups(t *testing.T, cli *redis.Client, prefix string, groups, keysPerGroup int) (full, empty int) {
	t.Helper()
	ctx := context.Background()
	for g := 1; g <= groups; g++ {
		keys := make([]string, keysPerGroup)
		for k := 0; k < keysPerGroup; k++ {
			keys[k] = fmt.Sprintf("%s:%d:%d", prefix, g, k)
		}
		vals, err := cli.MGet(ctx, keys...).Result()
		if err != nil {
			t.Fatalf("mget group %d: %v", g, err)
		}
		count := 0
		for _, v := range vals {
			if v != nil {
				count++
			}
		}
		switch count {
		case 0:
			empty++
		case keysPerGroup:
			full++
		default:
			t.Fatalf("partial transaction replicated/restored: group=%d keys=%d/%d", g, count, keysPerGroup)
		}
	}
	return full, empty
}

// TestStandaloneTransactionCrashRecovery 在持续事务写入中 kill -9，
// 重启后每个事务组必须 all-or-nothing。
func TestStandaloneTransactionCrashRecovery(t *testing.T) {
	n := startStandaloneAOF(t)
	ctx := context.Background()
	cli := redis.NewClient(&redis.Options{Addr: n.addr, DialTimeout: 2 * time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second})
	groupKeys := 100
	val := strings.Repeat("v", 256)

	var attempted int64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for g := 1; ; g++ {
			select {
			case <-stop:
				return
			default:
			}
			atomic.StoreInt64(&attempted, int64(g))
			pipe := cli.TxPipeline()
			for k := 0; k < groupKeys; k++ {
				pipe.Set(ctx, fmt.Sprintf("crashtx:%d:%d", g, k), val, 0)
			}
			_, _ = pipe.Exec(ctx)
		}
	}()
	time.Sleep(300 * time.Millisecond)
	if err := n.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill: %v", err)
	}
	_ = n.cmd.Wait()
	close(stop)
	<-done
	_ = cli.Close()
	maxG := int(atomic.LoadInt64(&attempted))
	if maxG < 2 {
		t.Fatalf("writer did not run enough groups: %d", maxG)
	}

	// 使用同一数据目录重启，AOF 重放后不允许出现半个事务。
	n2 := startNode(t, n.conf, n.dir, n.port, n.metricsAddr)
	_ = n2
	cli2 := redis.NewClient(&redis.Options{Addr: n.addr, DialTimeout: 2 * time.Second})
	defer cli2.Close()
	full, _ := verifyTxGroups(t, cli2, "crashtx", maxG, groupKeys)
	if full == 0 {
		t.Fatalf("no complete transaction recovered (groups=%d)", maxG)
	}
}

// TestReplicationTransactionKillMaster 在主从复制事务流中 kill -9 主节点：
// - 副本上已收到的事务必须 all-or-nothing（不能只重放 MULTI 队列的一部分）；
// - 主节点重启后 AOF 中的事务也必须 all-or-nothing。
func TestReplicationTransactionKillMaster(t *testing.T) {
	masterDir := t.TempDir()
	replicaDir := t.TempDir()
	mPort := allocPort(t)
	rPort := allocPort(t)
	masterConf := writeConf(t, masterDir, fmt.Sprintf(`
bind 127.0.0.1
port %d
dir %s
appendonly yes
appendfilename master.aof
appendfsync everysec
`, mPort, masterDir))
	replicaConf := writeConf(t, replicaDir, fmt.Sprintf(`
bind 127.0.0.1
port %d
dir %s
appendonly yes
appendfilename replica.aof
appendfsync everysec
`, rPort, replicaDir))
	master := startNode(t, masterConf, masterDir, mPort, "")
	replica := startNode(t, replicaConf, replicaDir, rPort, "")
	ctx := context.Background()
	mcli := redis.NewClient(&redis.Options{Addr: master.addr, DialTimeout: 2 * time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second})
	defer mcli.Close()
	rcli := redis.NewClient(&redis.Options{Addr: replica.addr, DialTimeout: 2 * time.Second})
	defer rcli.Close()

	if err := rcli.SlaveOf(ctx, "127.0.0.1", strconv.Itoa(mPort)).Err(); err != nil {
		t.Fatalf("slaveof: %v", err)
	}
	waitReplicaConnected(t, master.addr, 1)

	groupKeys := 40
	val := strings.Repeat("z", 128)
	var attempted int64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for g := 1; ; g++ {
			select {
			case <-stop:
				return
			default:
			}
			atomic.StoreInt64(&attempted, int64(g))
			pipe := mcli.TxPipeline()
			for k := 0; k < groupKeys; k++ {
				pipe.Set(ctx, fmt.Sprintf("repltx:%d:%d", g, k), val, 0)
			}
			_, _ = pipe.Exec(ctx)
		}
	}()
	time.Sleep(250 * time.Millisecond)
	if err := master.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill master: %v", err)
	}
	_ = master.cmd.Wait()
	close(stop)
	<-done
	_ = mcli.Close()
	maxG := int(atomic.LoadInt64(&attempted))
	if maxG < 2 {
		t.Fatalf("writer did not run enough groups: %d", maxG)
	}

	// 等副本把已收到的字节处理完（kill 会让复制连接 EOF）。
	time.Sleep(500 * time.Millisecond)
	// 通过 INFO replication 确认副本 role 仍是 slave；READONLY 读允许。
	full, _ := verifyTxGroups(t, rcli, "repltx", maxG, groupKeys)
	if full == 0 {
		t.Fatalf("replica did not receive any complete transaction (groups=%d)", maxG)
	}

	// 重启主节点，验证主自己的 AOF 也没有半个事务。
	master2 := startNode(t, masterConf, masterDir, mPort, "")
	_ = master2
	mcli2 := redis.NewClient(&redis.Options{Addr: master.addr, DialTimeout: 2 * time.Second})
	defer mcli2.Close()
	fullM, _ := verifyTxGroups(t, mcli2, "repltx", maxG, groupKeys)
	if fullM == 0 {
		t.Fatalf("master AOF did not recover any complete transaction")
	}
	// 修复上次断连：副本的 setupMaster 会自动重连；恢复后仍应数据一致（抽样对比 DBSIZE）。
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		rLen, err1 := rcli.DBSize(ctx).Result()
		mLen, err2 := mcli2.DBSize(ctx).Result()
		if err1 == nil && err2 == nil && rLen == mLen {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	rLen, _ := rcli.DBSize(ctx).Result()
	mLen, _ := mcli2.DBSize(ctx).Result()
	t.Fatalf("replica did not catch up after master restart: replica=%d master=%d", rLen, mLen)
}
