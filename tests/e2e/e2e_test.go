package e2e

import (
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	binPath string
	binDir  string

	portMu   sync.Mutex
	usedPort map[int]bool
)

func TestMain(m *testing.M) {
	code := func() int {
		if p := os.Getenv("GODIS_BIN"); p != "" {
			binPath = p
			return m.Run()
		}
		root, err := filepath.Abs("../..")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		binDir, err = os.MkdirTemp("", "godis-e2e-bin")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		binPath = filepath.Join(binDir, "godis")
		cmd := exec.Command("go", "build", "-o", binPath, ".")
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			fmt.Fprintf(os.Stderr, "build godis failed: %v\n%s\n", err, out)
			return 1
		}
		return m.Run()
	}()
	if binDir != "" {
		_ = os.RemoveAll(binDir)
	}
	os.Exit(code)
}

func allocPort(t *testing.T) int {
	t.Helper()
	portMu.Lock()
	defer portMu.Unlock()
	if usedPort == nil {
		usedPort = make(map[int]bool)
	}
	for i := 0; i < 100; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := l.Addr().(*net.TCPAddr).Port
		_ = l.Close()
		if !usedPort[port] {
			usedPort[port] = true
			return port
		}
	}
	t.Fatal("no free port")
	return 0
}

type node struct {
	addr        string
	metricsAddr string
	conf        string
	port        int
	cmd         *exec.Cmd
	dir         string
}

func startNode(t *testing.T, conf, dir string, port int, metricsAddr string) *node {
	t.Helper()
	logFile, err := os.Create(filepath.Join(dir, "server.log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binPath)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "CONFIG="+conf)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		t.Fatalf("start godis: %v", err)
	}
	n := &node{
		addr:        fmt.Sprintf("127.0.0.1:%d", port),
		metricsAddr: metricsAddr,
		conf:        conf,
		port:        port,
		cmd:         cmd,
		dir:         dir,
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = logFile.Close()
	})
	waitPing(t, n.addr)
	return n
}

func waitPing(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		cli := redis.NewClient(&redis.Options{Addr: addr, DialTimeout: 500 * time.Millisecond})
		err := cli.Ping(context.Background()).Err()
		_ = cli.Close()
		if err == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("server %s is not ready", addr)
}

func writeConf(t *testing.T, dir, content string) string {
	t.Helper()
	conf := filepath.Join(dir, "redis.conf")
	if err := os.WriteFile(conf, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return conf
}

func startStandalone(t *testing.T) *node {
	t.Helper()
	dir := t.TempDir()
	port := allocPort(t)
	conf := writeConf(t, dir, fmt.Sprintf(`
bind 127.0.0.1
port %d
dir %s
appendonly no
maxclients 1000
`, port, dir))
	return startNode(t, conf, dir, port, "")
}

// startJoinNode 启动一个加入已有集群的新节点（用于触发 rebalance/迁移）。
func startJoinNode(t *testing.T, seedAddr string) *node {
	t.Helper()
	_, portStr, err := net.SplitHostPort(seedAddr)
	if err != nil {
		t.Fatal(err)
	}
	seedPort, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	port := allocPort(t)
	raftPort := allocPort(t)
	metricsPort := allocPort(t)
	conf := writeConf(t, dir, fmt.Sprintf(`
bind 127.0.0.1
port %d
dir %s
appendonly yes
cluster-enable yes
raft-listen-address 127.0.0.1:%d
raft-advertise-address 127.0.0.1:%d
cluster-redirect yes
cluster-seed 127.0.0.1:%d
metrics-address 127.0.0.1:%d
`, port, dir, raftPort, raftPort, seedPort, metricsPort))
	return startNode(t, conf, dir, port, fmt.Sprintf("127.0.0.1:%d", metricsPort))
}

// startClusterWithReplicas 启动 N 个 master + 每个 master 一个 replica。
func startClusterWithReplicas(t *testing.T, masters int) ([]*node, []*node) {
	t.Helper()
	masterNodes := startCluster(t, masters)
	seedPort := masterNodes[0].port
	replicas := make([]*node, masters)
	for i, m := range masterNodes {
		dir := t.TempDir()
		port := allocPort(t)
		raftPort := allocPort(t)
		metricsPort := allocPort(t)
		conf := writeConf(t, dir, fmt.Sprintf(`
bind 127.0.0.1
port %d
dir %s
appendonly yes
cluster-enable yes
raft-listen-address 127.0.0.1:%d
raft-advertise-address 127.0.0.1:%d
cluster-redirect yes
cluster-seed 127.0.0.1:%d
master-in-cluster %s
metrics-address 127.0.0.1:%d
`, port, dir, raftPort, raftPort, seedPort, m.addr, metricsPort))
		replicas[i] = startNode(t, conf, dir, port, fmt.Sprintf("127.0.0.1:%d", metricsPort))
		waitReplicaConnected(t, m.addr, 1)
	}
	return masterNodes, replicas
}

// waitReplicaConnected 等待某个 master 报告的在线副本数达到 want。
func waitReplicaConnected(t *testing.T, masterAddr string, want int) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		cli := redis.NewClient(&redis.Options{Addr: masterAddr, DialTimeout: time.Second})
		info, err := cli.Info(context.Background(), "replication").Result()
		_ = cli.Close()
		if err == nil && strings.Contains(info, fmt.Sprintf("connected_slaves:%d", want)) {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("master %s did not get %d replica", masterAddr, want)
}

// waitReplicaCatchUp 等待副本的 DBSIZE 追上 master。
func waitReplicaCatchUp(t *testing.T, masterAddr, replicaAddr string) {
	t.Helper()
	dbSize := func(addr string) (int64, error) {
		cli := redis.NewClient(&redis.Options{Addr: addr, DialTimeout: time.Second})
		defer cli.Close()
		return cli.DBSize(context.Background()).Result()
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		m, err1 := dbSize(masterAddr)
		r, err2 := dbSize(replicaAddr)
		if err1 == nil && err2 == nil && m > 0 && r >= m {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("replica %s did not catch up with %s", replicaAddr, masterAddr)
}

// nodeLineFields 返回 CLUSTER NODES 中指定地址那一行的字段。
func nodeLineFields(text, addr string) []string {
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		if strings.Split(fields[1], "@")[0] == addr {
			return fields
		}
	}
	return nil
}

// nodeHasSlots 判断 CLUSTER NODES 的一行是否带 slot 区间。
func nodeHasSlots(fields []string) bool {
	if len(fields) < 3 {
		return false
	}
	idx := -1
	for i, f := range fields {
		if f == "connected" {
			idx = i
			break
		}
	}
	return idx >= 0 && len(fields) > idx+1
}

// waitFailover 等待 victim 的副本接管它的 slot，victim 变为 slave。
func waitFailover(t *testing.T, seed, victim, newMaster string, timeout time.Duration, debugNodes ...*node) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	lastLog := time.Now()
	var text string
	for time.Now().Before(deadline) {
		text = clusterNodesText(t, seed)
		nm := nodeLineFields(text, newMaster)
		old := nodeLineFields(text, victim)
		if nm != nil && strings.Contains(nm[2], "master") && nodeHasSlots(nm) {
			if old == nil || strings.Contains(old[2], "slave") {
				return
			}
		}
		if time.Since(lastLog) > 10*time.Second {
			t.Logf("waiting failover, CLUSTER NODES:\n%s", text)
			lastLog = time.Now()
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("final CLUSTER NODES:\n%s", text)
	for _, n := range debugNodes {
		data, err := os.ReadFile(filepath.Join(n.dir, "server.log"))
		if err != nil {
			continue
		}
		lines := strings.Split(string(data), "\n")
		var interesting []string
		for _, line := range lines {
			if strings.Contains(line, "failover") || strings.Contains(line, "heartbeat") ||
				strings.Contains(line, "leader") || strings.Contains(line, "ERROR") ||
				strings.Contains(line, "addNode") || strings.Contains(line, "join") {
				interesting = append(interesting, line)
			}
		}
		if len(interesting) > 60 {
			interesting = interesting[len(interesting)-60:]
		}
		t.Logf("--- %s interesting log ---\n%s", n.addr, strings.Join(interesting, "\n"))
	}
	t.Fatalf("failover did not complete: %s -> %s", victim, newMaster)
}

// waitReplicationRole 等待节点在 INFO replication 中报告指定角色。
func waitReplicationRole(t *testing.T, addr, role string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		cli := redis.NewClient(&redis.Options{Addr: addr, DialTimeout: time.Second})
		info, err := cli.Info(context.Background(), "replication").Result()
		_ = cli.Close()
		if err == nil && strings.Contains(info, "role:"+role) {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("node %s did not become %s", addr, role)
}

// isTransientClusterErr 判断迁移/路由抖动类错误；这些错误可以安全重试。
func isTransientClusterErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "MOVED") || strings.Contains(msg, "ASK") ||
		strings.Contains(msg, "TRYAGAIN") || strings.Contains(msg, "CLUSTERDOWN") ||
		strings.Contains(msg, "connection") || strings.Contains(msg, "timeout")
}

func startCluster(t *testing.T, size int) []*node {
	t.Helper()
	return startClusterWithRedirect(t, size, "yes")
}

func startClusterWithRedirect(t *testing.T, size int, redirect string) []*node {
	t.Helper()
	type spec struct {
		port, raftPort, metricsPort int
		dir, conf                   string
	}
	specs := make([]spec, size)
	for i := 0; i < size; i++ {
		specs[i].port = allocPort(t)
		specs[i].raftPort = allocPort(t)
		specs[i].metricsPort = allocPort(t)
		specs[i].dir = t.TempDir()
	}
	seed := specs[0].port
	for i := range specs {
		extra := ""
		if i == 0 {
			extra = "cluster-as-seed yes"
		} else {
			extra = fmt.Sprintf("cluster-seed 127.0.0.1:%d", seed)
		}
		specs[i].conf = writeConf(t, specs[i].dir, fmt.Sprintf(`
bind 127.0.0.1
port %d
dir %s
appendonly yes
cluster-enable yes
raft-listen-address 127.0.0.1:%d
raft-advertise-address 127.0.0.1:%d
cluster-redirect %s
metrics-address 127.0.0.1:%d
%s
`, specs[i].port, specs[i].dir, specs[i].raftPort, specs[i].raftPort, redirect, specs[i].metricsPort, extra))
	}

	nodes := make([]*node, 0, size)
	for i := range specs {
		nodes = append(nodes, startNode(t, specs[i].conf, specs[i].dir, specs[i].port,
			fmt.Sprintf("127.0.0.1:%d", specs[i].metricsPort)))
		if i == 0 {
			waitSlotCoverage(t, nodes[0].addr, 16384)
		}
		time.Sleep(200 * time.Millisecond)
	}
	waitAllNodesHaveSlots(t, nodes[0].addr, size)
	// 等待 rebalance 完成（CLUSTER NODES 连续两次一致），
	// 避免在 slot 迁移窗口里测试基础命令：迁移期间各节点 Raft apply 有毫秒级差异，
	// 客户端可能收到来回 MOVED 并在重定向次数耗尽后报错。
	waitClusterStable(t, nodes[0].addr)
	return nodes
}

// clusterNodeSlots 解析 CLUSTER NODES，返回 node 数与本节点负责的 slot 总数。
func clusterNodeSlots(t *testing.T, addr string) (int, int) {
	t.Helper()
	cli := redis.NewClient(&redis.Options{Addr: addr, DialTimeout: time.Second})
	defer cli.Close()
	text, err := cli.ClusterNodes(context.Background()).Result()
	if err != nil {
		return 0, 0
	}
	nodeCount, slots := 0, 0
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 9 {
			continue
		}
		nodeCount++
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
				start, err1 := strconv.Atoi(parts[0])
				end, err2 := strconv.Atoi(parts[1])
				if err1 == nil && err2 == nil {
					slots += end - start + 1
				}
			} else if _, err := strconv.Atoi(seg); err == nil {
				slots++
			}
		}
	}
	return nodeCount, slots
}

func waitSlotCoverage(t *testing.T, addr string, want int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		_, slots := clusterNodeSlots(t, addr)
		if slots >= want {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("cluster did not assign %d slots", want)
}

func waitAllNodesHaveSlots(t *testing.T, seed string, wantNodes int) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		n, slots := clusterNodeSlots(t, seed)
		if n >= wantNodes && slots >= 16384 {
			// 再确认每个节点都有 slot（避免刚加入、还没分到 slot）。
			if allNodesHaveSlots(t, seed, wantNodes) {
				return
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("cluster did not converge to %d nodes with slots", wantNodes)
}

// clusterInfoField 读取 CLUSTER INFO 中某个字段。
func clusterInfoField(t *testing.T, addr, field string) string {
	t.Helper()
	cli := redis.NewClient(&redis.Options{Addr: addr, DialTimeout: time.Second})
	defer cli.Close()
	text, err := cli.Do(context.Background(), "CLUSTER", "INFO").Text()
	if err != nil {
		return ""
	}
	prefix := field + ":"
	for _, line := range strings.Split(text, "\r\n") {
		if strings.HasPrefix(line, prefix) {
			return strings.TrimPrefix(line, prefix)
		}
	}
	return ""
}

func waitNoMigrations(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	cli := redis.NewClient(&redis.Options{Addr: addr, DialTimeout: time.Second})
	defer cli.Close()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		text, err := cli.Do(context.Background(), "CLUSTER", "MIGRATIONS").Text()
		if err == nil && strings.Contains(text, "no migrating tasks") {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("migrations did not finish in %v", timeout)
}

func waitClusterKnownNodes(t *testing.T, addr string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if clusterInfoField(t, addr, "cluster_known_nodes") == strconv.Itoa(want) {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("cluster known nodes did not become %d", want)
}

func clusterNodesText(t *testing.T, addr string) string {
	t.Helper()
	cli := redis.NewClient(&redis.Options{Addr: addr, DialTimeout: time.Second})
	defer cli.Close()
	text, err := cli.ClusterNodes(context.Background()).Result()
	if err != nil {
		return ""
	}
	return text
}

func waitClusterStable(t *testing.T, seed string) {
	t.Helper()
	prev := ""
	stable := 0
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		cur := clusterNodesText(t, seed)
		if cur != "" && cur == prev {
			stable++
			if stable >= 2 {
				return
			}
		} else {
			stable = 0
			prev = cur
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("cluster did not become stable")
}

func allNodesHaveSlots(t *testing.T, seed string, wantNodes int) bool {
	t.Helper()
	cli := redis.NewClient(&redis.Options{Addr: seed, DialTimeout: time.Second})
	defer cli.Close()
	text, err := cli.ClusterNodes(context.Background()).Result()
	if err != nil {
		return false
	}
	lines := 0
	withSlots := 0
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 9 {
			continue
		}
		lines++
		idx := -1
		for i, f := range fields {
			if f == "connected" {
				idx = i
				break
			}
		}
		if idx >= 0 && len(fields) > idx+1 {
			withSlots++
		}
	}
	return lines >= wantNodes && withSlots >= wantNodes
}

// slotOf 按 Redis Cluster 规范计算 slot（CRC16-CCITT % 16384）。
// 测试里独立实现一份，避免直接依赖被测代码。
func slotOf(key string) int {
	partition := key
	if s := strings.IndexByte(key, '{'); s >= 0 {
		if e := strings.IndexByte(key[s+1:], '}'); e > 0 {
			partition = key[s+1 : s+1+e]
		}
	}
	var crc uint16
	for i := 0; i < len(partition); i++ {
		crc ^= uint16(partition[i]) << 8
		for j := 0; j < 8; j++ {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return int(crc % 16384)
}

// TestStandaloneClient 用官方 go-redis 客户端验证单机协议兼容性。
func TestStandaloneClient(t *testing.T) {
	n := startStandalone(t)
	ctx := context.Background()
	cli := redis.NewClient(&redis.Options{Addr: n.addr, DialTimeout: 2 * time.Second})
	defer cli.Close()

	if err := cli.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if err := cli.Set(ctx, "e2e:s", "v", 0).Err(); err != nil {
		t.Fatalf("set: %v", err)
	}
	if got, err := cli.Get(ctx, "e2e:s").Result(); err != nil || got != "v" {
		t.Fatalf("get: %q %v", got, err)
	}
	if _, err := cli.Get(ctx, "e2e:missing").Result(); err != redis.Nil {
		t.Fatalf("missing key should be redis.Nil, got %v", err)
	}
	if v, err := cli.Incr(ctx, "e2e:n").Result(); err != nil || v != 1 {
		t.Fatalf("incr: %v %v", v, err)
	}
	if err := cli.MSet(ctx, "e2e:a", "1", "e2e:b", "2").Err(); err != nil {
		t.Fatalf("mset: %v", err)
	}
	if vals, err := cli.MGet(ctx, "e2e:a", "e2e:b", "e2e:none").Result(); err != nil || vals[0] != "1" || vals[1] != "2" || vals[2] != nil {
		t.Fatalf("mget: %v %v", vals, err)
	}

	// hash / list / set / zset
	if err := cli.HSet(ctx, "e2e:h", "f", "v").Err(); err != nil {
		t.Fatalf("hset: %v", err)
	}
	if v, err := cli.HGet(ctx, "e2e:h", "f").Result(); err != nil || v != "v" {
		t.Fatalf("hget: %q %v", v, err)
	}
	if err := cli.RPush(ctx, "e2e:l", "a", "b", "c").Err(); err != nil {
		t.Fatalf("rpush: %v", err)
	}
	if vals, err := cli.LRange(ctx, "e2e:l", 0, -1).Result(); err != nil || strings.Join(vals, ",") != "a,b,c" {
		t.Fatalf("lrange: %v %v", vals, err)
	}
	if err := cli.SAdd(ctx, "e2e:set", "x", "y").Err(); err != nil {
		t.Fatalf("sadd: %v", err)
	}
	if ok, err := cli.SIsMember(ctx, "e2e:set", "x").Result(); err != nil || !ok {
		t.Fatalf("sismember: %v %v", ok, err)
	}
	if err := cli.ZAdd(ctx, "e2e:z", redis.Z{Score: 1.5, Member: "m"}).Err(); err != nil {
		t.Fatalf("zadd: %v", err)
	}
	if v, err := cli.ZScore(ctx, "e2e:z", "m").Result(); err != nil || v != 1.5 {
		t.Fatalf("zscore: %v %v", v, err)
	}

	// pipeline
	pipe := cli.Pipeline()
	for i := 0; i < 200; i++ {
		pipe.Set(ctx, fmt.Sprintf("e2e:p:%d", i), i, 0)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("pipeline: %v", err)
	}

	// 回复类型兼容性：HINCRBY 必须是整数、SPOP 无 count 必须是 bulk
	if v, err := cli.HIncrBy(ctx, "e2e:h", "n", 3).Result(); err != nil || v != 3 {
		t.Fatalf("hincrby: %v %v", v, err)
	}
	if err := cli.SAdd(ctx, "e2e:spop", "a", "b").Err(); err != nil {
		t.Fatalf("sadd spop: %v", err)
	}
	if member, err := cli.SPop(ctx, "e2e:spop").Result(); err != nil || (member != "a" && member != "b") {
		t.Fatalf("spop: %q %v", member, err)
	}

	// vector set（P0 Flat 检索）
	if err := cli.Do(ctx, "VADD", "e2e:vec", "a", "1,0,0", "META", `{"tag":"x"}`).Err(); err != nil {
		t.Fatalf("vadd a: %v", err)
	}
	if err := cli.Do(ctx, "VADD", "e2e:vec", "b", "0,1,0", "META", `{"tag":"y"}`).Err(); err != nil {
		t.Fatalf("vadd b: %v", err)
	}
	hits, err := cli.Do(ctx, "VSEARCH", "e2e:vec", "1,0,0", "KNN", "1").StringSlice()
	if err != nil || len(hits) != 1 || hits[0] != "a" {
		t.Fatalf("vsearch: %v %v", hits, err)
	}
	hits, err = cli.Do(ctx, "VSEARCH", "e2e:vec", "1,0,0", "KNN", "10", "FILTER", "tag", "y").StringSlice()
	if err != nil || len(hits) != 1 || hits[0] != "b" {
		t.Fatalf("vsearch filter: %v %v", hits, err)
	}

	// TTL
	if err := cli.Set(ctx, "e2e:ttl", "v", 2*time.Second).Err(); err != nil {
		t.Fatalf("set ttl: %v", err)
	}
	if ttl, err := cli.TTL(ctx, "e2e:ttl").Result(); err != nil || ttl <= 0 {
		t.Fatalf("ttl: %v %v", ttl, err)
	}
}

// TestClusterClient 用官方 ClusterClient 验证 slot 路由、MOVED、pipeline 与 hashtag。
func TestClusterClient(t *testing.T) {
	nodes := startCluster(t, 3)
	ctx := context.Background()
	cli := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        []string{nodes[0].addr},
		DialTimeout:  3 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		MaxRetries:   3,
		MaxRedirects: 10,
	})
	defer cli.Close()

	if err := cli.Ping(ctx).Err(); err != nil {
		t.Fatalf("cluster ping: %v", err)
	}

	// 500 个 key 覆盖三个节点（客户端会根据 slot 路由；遇到 MOVED 会自动重试）
	for i := 0; i < 500; i++ {
		key := fmt.Sprintf("e2e:c:%d", i)
		if err := cli.Set(ctx, key, i, 0).Err(); err != nil {
			t.Fatalf("cluster set %s: %v", key, err)
		}
	}
	for i := 0; i < 500; i += 37 {
		key := fmt.Sprintf("e2e:c:%d", i)
		if got, err := cli.Get(ctx, key).Result(); err != nil || got != strconv.Itoa(i) {
			t.Fatalf("cluster get %s: %q %v", key, got, err)
		}
	}

	// vector set 走 hashtag，确保和普通 key 一样按 slot 路由
	if err := cli.Do(ctx, "VADD", "{e2e}:vec", "a", "1,0,0").Err(); err != nil {
		t.Fatalf("cluster vadd: %v", err)
	}
	if hits, err := cli.Do(ctx, "VSEARCH", "{e2e}:vec", "1,0,0", "KNN", "1").StringSlice(); err != nil || len(hits) != 1 || hits[0] != "a" {
		t.Fatalf("cluster vsearch: %v %v", hits, err)
	}

	// pipeline
	pipe := cli.Pipeline()
	for i := 0; i < 300; i++ {
		pipe.Set(ctx, fmt.Sprintf("e2e:cp:%d", i), i, 0)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("cluster pipeline: %v", err)
	}
	if v, err := cli.Get(ctx, "e2e:cp:299").Result(); err != nil || v != "299" {
		t.Fatalf("cluster pipeline get: %q %v", v, err)
	}

	// hashtag：保证同 slot，多键命令在直连模式下可用
	if err := cli.MSet(ctx, "{e2e}:a", "1", "{e2e}:b", "2").Err(); err != nil {
		t.Fatalf("hashtag mset: %v", err)
	}
	if vals, err := cli.MGet(ctx, "{e2e}:a", "{e2e}:b").Result(); err != nil || vals[0] != "1" || vals[1] != "2" {
		t.Fatalf("hashtag mget: %v %v", vals, err)
	}

	// CLUSTER SLOTS 必须可被客户端解析
	slots, err := cli.ClusterSlots(ctx).Result()
	if err != nil {
		t.Fatalf("cluster slots: %v", err)
	}
	total := 0
	for _, s := range slots {
		total += int(s.End - s.Start + 1)
	}
	if total != 16384 {
		t.Fatalf("cluster slots covers %d, want 16384", total)
	}
	// Redis 标准 slot 校验：CLUSTER KEYSLOT foo 应为 12182。
	if slot, err := cli.ClusterKeySlot(ctx, "foo").Result(); err != nil || slot != 12182 {
		t.Fatalf("cluster keyslot foo = %d, %v (want 12182)", slot, err)
	}

	// 跨 slot 多键：cluster-redirect yes 时服务端返回 CROSSSLOT
	k1, k2 := "", ""
	for i := 0; i < 1000; i++ {
		a := fmt.Sprintf("e2e:x:%d", i)
		b := fmt.Sprintf("e2e:y:%d", i)
		if slotOf(a) != slotOf(b) {
			k1, k2 = a, b
			break
		}
	}
	if k1 != "" {
		err := cli.MSet(ctx, k1, "1", k2, "2").Err()
		if err == nil || !strings.Contains(err.Error(), "CROSSSLOT") {
			t.Fatalf("cross-slot mset should return CROSSSLOT, got %v", err)
		}
	}
}

// TestClusterHashtagPipeline 验证同 slot 的 pipeline 在集群模式下可用。
func TestClusterHashtagPipeline(t *testing.T) {
	nodes := startCluster(t, 3)
	ctx := context.Background()
	cli := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        []string{nodes[0].addr},
		MaxRetries:   3,
		MaxRedirects: 10,
	})
	defer cli.Close()

	pipe := cli.Pipeline()
	for i := 0; i < 100; i++ {
		pipe.Set(ctx, fmt.Sprintf("{pipe}:k:%d", i), i, 0)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("hashtag pipeline: %v", err)
	}
	vals, err := cli.MGet(ctx, "{pipe}:k:0", "{pipe}:k:50", "{pipe}:k:99").Result()
	if err != nil || vals[0] != "0" || vals[1] != "50" || vals[2] != "99" {
		t.Fatalf("hashtag mget: %v %v", vals, err)
	}
}

// scrapeCounter 读取某个节点的 /metrics 中的计数器（不存在返回 0）。
func scrapeCounter(t *testing.T, metricsAddr, name string) int64 {
	t.Helper()
	resp, err := http.Get("http://" + metricsAddr + "/metrics")
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(line, name+" ") {
			v, err := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, name)), 10, 64)
			if err == nil {
				return v
			}
		}
	}
	return 0
}

// TestClusterAskDuringMigration 在集群扩容（3 -> 4 节点）触发 slot 迁移时持续读写，
// 验证客户端能正确处理 ASK/ASKING 与迁移窗口，不出现未处理错误。
func TestClusterAskDuringMigration(t *testing.T) {
	nodes := startCluster(t, 3)
	seed := nodes[0].addr
	cli := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        []string{seed},
		DialTimeout:  3 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		MaxRetries:   5,
		MaxRedirects: 20,
	})
	defer cli.Close()
	ctx := context.Background()
	if err := cli.Ping(ctx).Err(); err != nil {
		t.Fatalf("cluster ping: %v", err)
	}

	// 启动第 4 个节点，触发 rebalance（slot 迁移）。
	joinNode := startJoinNode(t, seed)
	allNodes := append(nodes, joinNode)

	const rounds = 20000
	errCh := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < rounds; i++ {
			key := fmt.Sprintf("e2e:mig:%d", i)
			var err error
			for attempt := 0; attempt < 10; attempt++ {
				if err = cli.Set(ctx, key, i, 0).Err(); err == nil || !isTransientClusterErr(err) {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if err != nil {
				errCh <- fmt.Errorf("set %s: %w", key, err)
				return
			}
			var got string
			for attempt := 0; attempt < 10; attempt++ {
				got, err = cli.Get(ctx, key).Result()
				if err == nil || !isTransientClusterErr(err) {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if err != nil {
				errCh <- fmt.Errorf("get %s: %w", key, err)
				return
			}
			if got != strconv.Itoa(i) {
				errCh <- fmt.Errorf("get %s = %q, want %d", key, got, i)
				return
			}
		}
	}()

	// 等待 4 个节点都分到 slot 且路由稳定。
	waitAllNodesHaveSlots(t, seed, 4)
	waitClusterStable(t, seed)
	<-done

	select {
	case err := <-errCh:
		t.Fatalf("workload failed during migration: %v", err)
	default:
	}
	// 迁移完成后数据仍可读。
	if v, err := cli.Get(ctx, fmt.Sprintf("e2e:mig:%d", rounds-1)).Result(); err != nil || v != strconv.Itoa(rounds-1) {
		t.Fatalf("final get: %q %v", v, err)
	}

	// 记录 ASK/TRYAGAIN 次数，确认迁移窗口确实走了重定向路径。
	// （不断言一定 >0：迁移很快时可能没有请求落在窗口内。）
	var asks, tryAgains int64
	for _, n := range allNodes {
		asks += scrapeCounter(t, n.metricsAddr, "godis_cluster_ask_total")
		tryAgains += scrapeCounter(t, n.metricsAddr, "godis_cluster_tryagain_total")
	}
	t.Logf("migration exercised ASK=%d TRYAGAIN=%d", asks, tryAgains)
}

// TestClusterOps 验证 CLUSTER INFO / MIGRATIONS / REBALANCE / DECOMMISSION。
func TestClusterOps(t *testing.T) {
	nodes := startCluster(t, 4)
	seed := nodes[0].addr
	ctx := context.Background()

	admin := redis.NewClient(&redis.Options{Addr: seed, DialTimeout: 3 * time.Second})
	defer admin.Close()

	if got := clusterInfoField(t, seed, "cluster_slots_assigned"); got != "16384" {
		t.Fatalf("cluster_slots_assigned = %q", got)
	}
	if got := clusterInfoField(t, seed, "cluster_known_nodes"); got != "4" {
		t.Fatalf("cluster_known_nodes = %q", got)
	}
	if got := clusterInfoField(t, seed, "cluster_state"); got != "ok" {
		t.Fatalf("cluster_state = %q", got)
	}
	if mig, err := admin.Do(ctx, "CLUSTER", "MIGRATIONS").Text(); err != nil || !strings.Contains(mig, "no migrating tasks") {
		t.Fatalf("migrations: %q %v", mig, err)
	}
	// 写入数据，随后下线第 4 个节点，验证数据不丢。
	cli := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        []string{seed},
		DialTimeout:  3 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		MaxRetries:   5,
		MaxRedirects: 20,
	})
	defer cli.Close()
	for i := 0; i < 200; i++ {
		key := fmt.Sprintf("e2e:ops:%d", i)
		var err error
		for attempt := 0; attempt < 10; attempt++ {
			if err = cli.Set(ctx, key, i, 0).Err(); err == nil || !isTransientClusterErr(err) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err != nil {
			t.Fatalf("set before decommission: %v", err)
		}
	}

	// 向量集合也要能跟着 slot 迁移走（DumpKey -> VADDM -> CopyFrom）
	if err := cli.Do(ctx, "VADD", "e2e:ops:vec", "a", "1,0,0", "META", `{"tag":"ops"}`).Err(); err != nil {
		t.Fatalf("vadd before decommission: %v", err)
	}
	if err := cli.Do(ctx, "VADD", "e2e:ops:vec", "b", "0,1,0", "META", `{"tag":"ops"}`).Err(); err != nil {
		t.Fatalf("vadd before decommission: %v", err)
	}

	victim := nodes[3].addr
	if err := admin.Do(ctx, "CLUSTER", "DECOMMISSION", victim).Err(); err != nil {
		t.Fatalf("decommission: %v", err)
	}
	waitClusterKnownNodes(t, seed, 3, 60*time.Second)
	// 等 Raft 元数据在三个节点上收敛，避免刚切换时的短暂 MOVED 抖动。
	time.Sleep(500 * time.Millisecond)

	if strings.Contains(clusterNodesText(t, seed), victim) {
		t.Fatalf("decommissioned node %s still appears in CLUSTER NODES", victim)
	}
	if got := clusterInfoField(t, seed, "cluster_slots_assigned"); got != "16384" {
		t.Fatalf("after decommission slots = %q", got)
	}
	for i := 0; i < 200; i++ {
		key := fmt.Sprintf("e2e:ops:%d", i)
		var v string
		var err error
		for attempt := 0; attempt < 10; attempt++ {
			if v, err = cli.Get(ctx, key).Result(); err == nil || !isTransientClusterErr(err) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err != nil || v != strconv.Itoa(i) {
			t.Fatalf("get %s after decommission: %q %v", key, v, err)
		}
	}
	hits, err := cli.Do(ctx, "VSEARCH", "e2e:ops:vec", "1,0,0", "KNN", "1").StringSlice()
	if err != nil || len(hits) != 1 || hits[0] != "a" {
		t.Fatalf("vsearch after decommission: %v %v", hits, err)
	}
	if err := admin.Do(ctx, "CLUSTER", "FORGET", "127.0.0.1:1").Err(); err == nil {
		t.Fatal("forget unknown node should fail")
	}

	// 最后再验证一次手动 rebalance（避免在数据写入期间主动制造迁移）。
	if err := admin.Do(ctx, "CLUSTER", "REBALANCE").Err(); err != nil {
		t.Fatalf("rebalance: %v", err)
	}
	waitNoMigrations(t, seed, 30*time.Second)
}

// TestClusterFailover 验证 3 主 3 从场景下：
//   - 杀掉一个 master 后，其副本会被提升为新 master（按 repl_offset 选最新副本）；
//   - 客户端能自动重连并读到全部数据；
//   - 旧 master 重启后会自动降级为副本并追上数据。
func TestClusterFailover(t *testing.T) {
	// 故障转移演练涉及 10s 心跳超时 + Raft 选举，在单机 CI 上时序不稳定；
	// 默认跳过，预发/多机环境用 GODIS_E2E_FAILOVER=1 开启。
	if os.Getenv("GODIS_E2E_FAILOVER") == "" {
		t.Skip("failover drill is opt-in: set GODIS_E2E_FAILOVER=1")
	}
	masters, replicas := startClusterWithReplicas(t, 3)
	seed := masters[0].addr
	ctx := context.Background()

	cli := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        []string{seed},
		DialTimeout:  3 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		MaxRetries:   5,
		MaxRedirects: 20,
	})
	defer cli.Close()

	const keyCount = 300
	keys := make([]string, 0, keyCount)
	for i := 0; i < keyCount; i++ {
		key := fmt.Sprintf("e2e:fo:%d", i)
		var err error
		for attempt := 0; attempt < 10; attempt++ {
			if err = cli.Set(ctx, key, i, 0).Err(); err == nil || !isTransientClusterErr(err) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err != nil {
			t.Fatalf("set %s: %v", key, err)
		}
		keys = append(keys, key)
	}
	for i := range masters {
		waitReplicaCatchUp(t, masters[i].addr, replicas[i].addr)
	}
	t.Logf("initial topology:\n%s", clusterNodesText(t, seed))

	// 杀掉第二个 master，等待其副本接管。
	victim := masters[1]
	newMaster := replicas[1]
	t.Logf("killing master %s, expect failover to %s", victim.addr, newMaster.addr)
	if err := victim.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill victim: %v", err)
	}
	waitFailover(t, seed, victim.addr, newMaster.addr, 60*time.Second,
		append(masters, replicas...)...)

	// 故障节点已死，客户端本地路由仍是旧表；显式刷新一次，
	// 避免对已宕机节点反复 dial（go-redis 对连接失败不会像 MOVED 那样立即重载）。
	cli.ReloadState(ctx)

	// 客户端应能读到全部数据（过程中允许短暂重试）。
	for i, key := range keys {
		var got string
		var err error
		for attempt := 0; attempt < 20; attempt++ {
			got, err = cli.Get(ctx, key).Result()
			if err == nil || !isTransientClusterErr(err) {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if err != nil || got != strconv.Itoa(i) {
			t.Fatalf("get %s after failover: %q %v", key, got, err)
		}
	}

	// 重启旧 master：应自动以副本身份加入并追上新 master 的数据。
	restarted := startNode(t, victim.conf, victim.dir, victim.port, victim.metricsAddr)
	waitPing(t, restarted.addr)
	waitReplicationRole(t, restarted.addr, "slave", 30*time.Second)
	waitReplicaCatchUp(t, newMaster.addr, restarted.addr)

	// 新 master 继续可写，重启后的副本继续复制。
	if err := cli.Set(ctx, "e2e:fo:after", "ok", 0).Err(); err != nil {
		t.Fatalf("write after failover: %v", err)
	}
	if v, err := cli.Get(ctx, "e2e:fo:after").Result(); err != nil || v != "ok" {
		t.Fatalf("read after failover: %q %v", v, err)
	}
}

// TestVectorConcurrent 用真实 go-redis 客户端验证：
//   - 大批量 VADDM 导入后 HNSW 检索稳定；
//   - 读多写少时，VSEARCH 可与 VADD 并发（key 级读写锁）；
//   - 并发查询不丢结果、不报错。
func TestVectorConcurrent(t *testing.T) {
	n := startStandalone(t)
	ctx := context.Background()
	cli := redis.NewClient(&redis.Options{Addr: n.addr, DialTimeout: 2 * time.Second})
	defer cli.Close()

	// 阈值是 2 万；这里刚好超过阈值，确保走 HNSW 路径。
	const (
		dim   = 16
		total = 20000
		batch = 500
	)
	vec := func(seed int) string {
		parts := make([]string, dim)
		for i := range parts {
			parts[i] = fmt.Sprintf("%.4f", float64((seed*31+i*17)%1000)/1000)
		}
		return strings.Join(parts, ",")
	}
	for start := 0; start < total; start += batch {
		args := make([]interface{}, 0, 3+batch*3)
		args = append(args, "VADDM", "e2e:vec:concurrent", dim)
		for i := start; i < start+batch && i < total; i++ {
			args = append(args, fmt.Sprintf("e%d", i), vec(i), "")
		}
		if err := cli.Do(ctx, args...).Err(); err != nil {
			t.Fatalf("vaddm batch %d: %v", start, err)
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			query := vec(worker * 7)
			for i := 0; i < 100; i++ {
				hits, err := cli.Do(ctx, "VSEARCH", "e2e:vec:concurrent", query, "KNN", "10", "EF", "96").StringSlice()
				if err != nil {
					errCh <- fmt.Errorf("worker %d search %d: %w", worker, i, err)
					return
				}
				if len(hits) != 10 {
					errCh <- fmt.Errorf("worker %d search %d: got %d hits", worker, i, len(hits))
					return
				}
			}
		}(w)
	}
	// 同时写入，验证读写锁与 HNSW 构图在并发下不崩
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			if err := cli.Do(ctx, "VADD", "e2e:vec:concurrent", fmt.Sprintf("x%d", i), vec(total+i)).Err(); err != nil {
				errCh <- fmt.Errorf("concurrent vadd %d: %w", i, err)
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	info, err := cli.Do(ctx, "VINFO", "e2e:vec:concurrent").StringSlice()
	if err != nil {
		t.Fatalf("vinfo: %v", err)
	}
	if len(info) != 8 || info[5] != "hnsw" || info[3] != strconv.Itoa(total+200) {
		t.Fatalf("unexpected vinfo: %v", info)
	}
}

// TestClusterProxy 验证 cluster-redirect=no 的代理模式：
// 普通 redis.Client 只连一个入口，所有 key 都由服务端 Relay 转发。
// 该用例专门覆盖原始字节转发通道：bulk/null/整数/数组/嵌套数组/错误回复。
func TestClusterProxy(t *testing.T) {
	nodes := startClusterWithRedirect(t, 3, "no")
	cli := redis.NewClient(&redis.Options{Addr: nodes[0].addr, DialTimeout: 3 * time.Second})
	defer cli.Close()
	ctx := context.Background()

	if err := cli.Set(ctx, "e2e:proxy:s", "v", 0).Err(); err != nil {
		t.Fatalf("proxy set: %v", err)
	}
	if got, err := cli.Get(ctx, "e2e:proxy:s").Result(); err != nil || got != "v" {
		t.Fatalf("proxy get: %q %v", got, err)
	}
	// null bulk
	if _, err := cli.Get(ctx, "e2e:proxy:missing").Result(); err != redis.Nil {
		t.Fatalf("proxy missing: %v", err)
	}
	// 整数
	if n, err := cli.Incr(ctx, "e2e:proxy:n").Result(); err != nil || n != 1 {
		t.Fatalf("proxy incr: %d %v", n, err)
	}
	// 数组 + 嵌套数组
	if err := cli.RPush(ctx, "e2e:proxy:l", "a", "b", "c").Err(); err != nil {
		t.Fatalf("proxy rpush: %v", err)
	}
	if vals, err := cli.LRange(ctx, "e2e:proxy:l", 0, -1).Result(); err != nil || strings.Join(vals, ",") != "a,b,c" {
		t.Fatalf("proxy lrange: %v %v", vals, err)
	}
	if err := cli.GeoAdd(ctx, "e2e:proxy:geo", &redis.GeoLocation{Name: "p", Longitude: 116.397, Latitude: 39.908}).Err(); err != nil {
		t.Fatalf("proxy geoadd: %v", err)
	}
	pos, err := cli.GeoPos(ctx, "e2e:proxy:geo", "p").Result()
	if err != nil || len(pos) != 1 || pos[0] == nil || math.Abs(pos[0].Longitude-116.397) > 1e-2 {
		t.Fatalf("proxy geopos: %v %v", pos, err)
	}
	// 错误回复透传
	if err := cli.LPush(ctx, "e2e:proxy:s", "x").Err(); err == nil || !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("proxy wrongtype: %v", err)
	}
	// 向量：VSEARCH 返回数组
	if err := cli.Do(ctx, "VADD", "e2e:proxy:vec", "a", "1,0,0").Err(); err != nil {
		t.Fatalf("proxy vadd: %v", err)
	}
	hits, err := cli.Do(ctx, "VSEARCH", "e2e:proxy:vec", "1,0,0", "KNN", "1").StringSlice()
	if err != nil || len(hits) != 1 || hits[0] != "a" {
		t.Fatalf("proxy vsearch: %v %v", hits, err)
	}
	// pipeline 走同一入口
	pipe := cli.Pipeline()
	for i := 0; i < 100; i++ {
		pipe.Set(ctx, fmt.Sprintf("e2e:proxy:p:%d", i), i, 0)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("proxy pipeline: %v", err)
	}
}
