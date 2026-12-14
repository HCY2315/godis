/*
 * godis-bench —— 集群感知压测客户端。
 *
 * 设计目标：
 *   - 支持两种模式：
 *       proxy   ：所有请求发往同一个入口节点，由服务端代理转发（默认行为）；
 *       cluster ：先读取 CLUSTER NODES 建立 slot -> 节点路由，客户端按 slot 直连；
 *   - 支持 pipeline（一次写 N 条命令再统一读回复），测服务端吞吐上限；
 *   - 支持多 key 命令（mset/mget/del），用于压测 TCC 跨 slot 路径；
 *   - 遇到 MOVED 自动刷新路由并重试一次（直连模式）。
 *
 * 使用示例：
 *   # 代理模式：打一个入口
 *   godis-bench -addr 127.0.0.1:7401 -mode proxy -op set -c 50 -P 32 -n 200000
 *
 *   # 直连模式：客户端按 slot 路由
 *   godis-bench -addr 127.0.0.1:7401 -mode cluster -op get -c 200 -P 64 -n 1000000
 *
 *   # 跨 slot 多键（会走 TCC / CROSSSLOT，取决于服务端配置）
 *   godis-bench -addr 127.0.0.1:7401 -mode proxy -op mset -mset-keys 5
 */
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/lib/utils"
)

const slotCount = utils.RedisSlotCount

var (
	seedAddrs = flag.String("addr", "127.0.0.1:6399", "seed address, comma separated fallback list")
	mode      = flag.String("mode", "cluster", "proxy | cluster")
	op        = flag.String("op", "set", "ping/set/get/incr/del/hset/hget/sadd/sismember/zadd/zscore/lpush/rpush/lpop/rpop/mset/mget")
	conns     = flag.Int("c", 50, "concurrent connections")
	total     = flag.Int("n", 200000, "total commands")
	pipe      = flag.Int("P", 1, "pipeline depth")
	keySpace  = flag.Int("keys", 10000, "key space size")
	valueSize = flag.Int("size", 100, "value size in bytes")
	msetKeys  = flag.Int("mset-keys", 5, "keys per mset/mget command")
	vecDim    = flag.Int("vdim", 128, "vector dimension for vadd/vsearch")
	vecCount  = flag.Int("vcount", 5000, "preloaded vectors for vsearch")
	timeout   = flag.Duration("timeout", 10*time.Second, "per-operation timeout")
	keyPrefix = flag.String("prefix", "bench", "key prefix")
)

// ---------------------------------------------------------------------------
// RESP 编码/读取（只实现压测需要的部分）
// ---------------------------------------------------------------------------

func encodeCmd(args ...string) []byte {
	buf := make([]byte, 0, 32)
	buf = append(buf, '*')
	buf = strconv.AppendInt(buf, int64(len(args)), 10)
	buf = append(buf, '\r', '\n')
	for _, a := range args {
		buf = append(buf, '$')
		buf = strconv.AppendInt(buf, int64(len(a)), 10)
		buf = append(buf, '\r', '\n')
		buf = append(buf, a...)
		buf = append(buf, '\r', '\n')
	}
	return buf
}

// readReply 读取一条完整 RESP 回复；返回错误回复的文本（首字符 '-'），否则返回 ""。
func readReply(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if len(line) < 2 {
		return "", errors.New("short reply")
	}
	switch line[0] {
	case '+', ':':
		return "", nil
	case '-':
		return strings.TrimSuffix(line[1:], "\r\n"), nil
	case '$':
		n, err := strconv.Atoi(strings.TrimSuffix(line[1:], "\r\n"))
		if err != nil {
			return "", err
		}
		if n < 0 {
			return "", nil // null bulk
		}
		if _, err := r.Discard(n + 2); err != nil {
			return "", err
		}
		return "", nil
	case '*':
		n, err := strconv.Atoi(strings.TrimSuffix(line[1:], "\r\n"))
		if err != nil {
			return "", err
		}
		for i := 0; i < n; i++ {
			if _, err := readReply(r); err != nil {
				return "", err
			}
		}
		return "", nil
	}
	return "", fmt.Errorf("unknown reply type %q", line)
}

// ---------------------------------------------------------------------------
// 路由表
// ---------------------------------------------------------------------------

type router struct {
	mu    sync.RWMutex
	slots []string // slot -> addr
	seed  string
}

func newRouter(seed string) *router {
	r := &router{slots: make([]string, slotCount), seed: seed}
	for i := range r.slots {
		r.slots[i] = seed
	}
	return r
}

func slotOf(key string) int {
	return int(utils.RedisClusterSlot(key))
}

func (r *router) pick(key string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.slots[slotOf(key)]
}

// refresh 通过 CLUSTER NODES 重新加载 slot 路由；失败时保留旧路由。
func (r *router) refresh() error {
	addr, err := r.queryNodes()
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.slots {
		r.slots[i] = addr[i]
	}
	return nil
}

func (r *router) queryNodes() ([]string, error) {
	c, err := net.DialTimeout("tcp", r.seed, *timeout)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(*timeout))
	if _, err := c.Write(encodeCmd("CLUSTER", "NODES")); err != nil {
		return nil, err
	}
	br := bufio.NewReaderSize(c, 64*1024)
	line, err := br.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(line, "$") {
		return nil, fmt.Errorf("unexpected CLUSTER NODES reply: %q", strings.TrimSpace(line))
	}
	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil || n < 0 {
		return nil, fmt.Errorf("invalid bulk length: %q", line)
	}
	body := make([]byte, n+2)
	if _, err := ioReadFull(br, body); err != nil {
		return nil, err
	}
	slots := make([]string, slotCount)
	for _, ln := range strings.Split(string(body[:n]), "\n") {
		fields := strings.Fields(ln)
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
				start, err1 := strconv.Atoi(parts[0])
				end, err2 := strconv.Atoi(parts[1])
				if err1 != nil || err2 != nil {
					continue
				}
				for s := start; s <= end && s < slotCount; s++ {
					slots[s] = addr
				}
			} else if s, err := strconv.Atoi(seg); err == nil && s < slotCount {
				slots[s] = addr
			}
		}
	}
	// 某些节点没有分配 slot（或解析失败）：回退到 seed，避免空地址。
	for i := range slots {
		if slots[i] == "" {
			slots[i] = r.seed
		}
	}
	return slots, nil
}

func ioReadFull(r *bufio.Reader, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := r.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// ---------------------------------------------------------------------------
// 连接管理
// ---------------------------------------------------------------------------

type connSet struct {
	mu sync.Mutex
	m  map[string]*peerConn
}

type peerConn struct {
	c  net.Conn
	br *bufio.Reader
	bw *bufio.Writer
}

func newConnSet() *connSet {
	return &connSet{m: make(map[string]*peerConn)}
}

func (cs *connSet) get(addr string) (*peerConn, error) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if pc, ok := cs.m[addr]; ok {
		return pc, nil
	}
	c, err := net.DialTimeout("tcp", addr, *timeout)
	if err != nil {
		return nil, err
	}
	pc := &peerConn{
		c:  c,
		br: bufio.NewReaderSize(c, 64*1024),
		bw: bufio.NewWriterSize(c, 64*1024),
	}
	cs.m[addr] = pc
	return pc, nil
}

func (cs *connSet) close() {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	for _, pc := range cs.m {
		_ = pc.c.Close()
	}
}

// ---------------------------------------------------------------------------
// 命令生成
// ---------------------------------------------------------------------------

func buildValue(size int) string {
	return strings.Repeat("x", size)
}

// benchVec / benchVDim 由 main 初始化，buildArgs 在热路径上直接复用。
var (
	benchVec  string
	benchVDim int
)

func buildVector(dim int, salt int) string {
	parts := make([]string, dim)
	for i := range parts {
		parts[i] = strconv.FormatFloat(float64((salt*17+i*13)%1000)/1000.0, 'f', 4, 64)
	}
	return strings.Join(parts, ",")
}

func buildArgs(opName string, keys []string, msetKeyCount, seq int, value string) []string {
	key := func(i int) string { return keys[i%len(keys)] }
	switch opName {
	case "ping":
		return []string{"PING"}
	case "set":
		return []string{"SET", key(seq), value}
	case "get":
		return []string{"GET", key(seq)}
	case "incr":
		return []string{"INCR", key(seq)}
	case "del":
		return []string{"DEL", key(seq)}
	case "hset":
		return []string{"HSET", key(seq), "f", value}
	case "hget":
		return []string{"HGET", key(seq), "f"}
	case "sadd":
		return []string{"SADD", key(seq), value}
	case "sismember":
		return []string{"SISMEMBER", key(seq), value}
	case "zadd":
		return []string{"ZADD", key(seq), "1", value}
	case "zscore":
		return []string{"ZSCORE", key(seq), value}
	case "lpush":
		return []string{"LPUSH", key(seq), value}
	case "rpush":
		return []string{"RPUSH", key(seq), value}
	case "lpop":
		return []string{"LPOP", key(seq)}
	case "rpop":
		return []string{"RPOP", key(seq)}
	case "lrange":
		return []string{"LRANGE", key(seq), "0", "20"}
	case "setbit":
		return []string{"SETBIT", key(seq), strconv.Itoa(seq % 100000), "1"}
	case "getbit":
		return []string{"GETBIT", key(seq), strconv.Itoa(seq % 100000)}
	case "geoadd":
		return []string{"GEOADD", key(seq), "116.397", "39.908", fmt.Sprintf("m%d", seq)}
	case "geopos":
		return []string{"GEOPOS", key(seq), "m0"}
	case "vadd":
		return []string{"VADD", key(seq), fmt.Sprintf("e%d", seq), benchVec}
	case "vsearch":
		return []string{"VSEARCH", "bench:vec", benchVec, "KNN", "10"}
	case "mset":
		args := []string{"MSET"}
		for i := 0; i < msetKeyCount; i++ {
			args = append(args, key(seq*msetKeyCount+i), value)
		}
		return args
	case "mget":
		args := []string{"MGET"}
		for i := 0; i < msetKeyCount; i++ {
			args = append(args, key(seq*msetKeyCount+i))
		}
		return args
	}
	return []string{"PING"}
}

func isValidOp(name string) bool {
	switch name {
	case "ping", "set", "get", "incr", "del", "hset", "hget", "sadd", "sismember",
		"zadd", "zscore", "lpush", "rpush", "lpop", "rpop", "lrange", "setbit", "getbit",
		"geoadd", "geopos", "vadd", "vsearch", "mset", "mget":
		return true
	}
	return false
}

// ---------------------------------------------------------------------------
// 压测执行
// ---------------------------------------------------------------------------

type pendingCmd struct {
	args  []string
	start time.Time
}

// preload 为读命令准备数据，避免压测“查不存在的 key”得到虚高 QPS。
// 只用于单机/代理模式；集群直连模式应让客户端按 slot 自行铺数据。
func preload(seed, opName, value string, keys []string, vdim, vcount int, mode string, rt *router) error {
	cs := newConnSet()
	defer cs.close()
	_, err := cs.get(seed)
	if err != nil {
		return err
	}
	writeBatch := func(cmds [][]string) error {
		// 直连模式必须按 slot 路由；否则 seed 会返回 MOVED。
		groups := map[string][][]string{seed: nil}
		if mode == "cluster" {
			groups = make(map[string][][]string, 4)
		}
		for _, args := range cmds {
			addr := seed
			if mode == "cluster" && len(args) > 1 {
				addr = rt.pick(args[1])
			}
			groups[addr] = append(groups[addr], args)
		}
		for addr, group := range groups {
			gpc, err := cs.get(addr)
			if err != nil {
				return err
			}
			for _, args := range group {
				if _, err := gpc.bw.Write(encodeCmd(args...)); err != nil {
					return err
				}
			}
			if err := gpc.bw.Flush(); err != nil {
				return err
			}
			for range group {
				errText, err := readReply(gpc.br)
				if err != nil {
					return err
				}
				if errText != "" {
					return fmt.Errorf("preload error: %s", errText)
				}
			}
		}
		return nil
	}

	switch opName {
	case "get":
		const batch = 1000
		for start := 0; start < len(keys); start += batch {
			end := start + batch
			if end > len(keys) {
				end = len(keys)
			}
			cmds := make([][]string, 0, end-start)
			for _, k := range keys[start:end] {
				cmds = append(cmds, []string{"SET", k, value})
			}
			if err := writeBatch(cmds); err != nil {
				return err
			}
		}
	case "hget", "sismember", "zscore", "getbit", "geopos", "lrange":
		const batch = 500
		for start := 0; start < len(keys); start += batch {
			end := start + batch
			if end > len(keys) {
				end = len(keys)
			}
			cmds := make([][]string, 0, (end-start)*10)
			for _, k := range keys[start:end] {
				switch opName {
				case "hget":
					cmds = append(cmds, []string{"HSET", k, "f", value})
				case "sismember":
					cmds = append(cmds, []string{"SADD", k, value})
				case "zscore":
					cmds = append(cmds, []string{"ZADD", k, "1", value})
				case "getbit":
					cmds = append(cmds, []string{"SETBIT", k, "1", "1"})
				case "geopos":
					cmds = append(cmds, []string{"GEOADD", k, "116.397", "39.908", "m0"})
				case "lrange":
					for i := 0; i < 10; i++ {
						cmds = append(cmds, []string{"RPUSH", k, fmt.Sprintf("v%d", i)})
					}
				}
			}
			if err := writeBatch(cmds); err != nil {
				return err
			}
		}
	case "vsearch":
		const batch = 200
		for start := 0; start < vcount; start += batch {
			end := start + batch
			if end > vcount {
				end = vcount
			}
			args := make([]string, 0, 3+(end-start)*3)
			args = append(args, "VADDM", "bench:vec", strconv.Itoa(vdim))
			for i := start; i < end; i++ {
				args = append(args, fmt.Sprintf("e%d", i), buildVector(vdim, i), "")
			}
			if err := writeBatch([][]string{args}); err != nil {
				return err
			}
		}
	}
	return nil
}

func main() {
	flag.Parse()
	if !isValidOp(*op) {
		fmt.Fprintf(os.Stderr, "unsupported op: %s\n", *op)
		os.Exit(2)
	}
	if *conns <= 0 || *total <= 0 || *pipe <= 0 {
		fmt.Fprintln(os.Stderr, "-c/-n/-P must be positive")
		os.Exit(2)
	}

	seeds := strings.Split(*seedAddrs, ",")
	seed := seeds[0]
	rt := newRouter(seed)
	if *mode == "cluster" {
		if err := rt.refresh(); err != nil {
			fmt.Fprintf(os.Stderr, "warn: load cluster routes failed (%v), fallback to seed\n", err)
		}
	}
	if *mode != "cluster" && *mode != "proxy" {
		fmt.Fprintf(os.Stderr, "unsupported mode: %s\n", *mode)
		os.Exit(2)
	}

	value := buildValue(*valueSize)
	// 预生成 key，避免在每条命令的热路径上做 fmt.Sprintf 分配。
	keys := make([]string, *keySpace)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s:%d", *keyPrefix, i)
	}
	perWorker := *total / *conns
	if perWorker == 0 {
		perWorker = 1
	}

	benchVDim = *vecDim
	benchVec = buildVector(*vecDim, 7)
	if err := preload(seed, *op, value, keys, *vecDim, *vecCount, *mode, rt); err != nil {
		fmt.Fprintf(os.Stderr, "preload failed: %v\n", err)
		os.Exit(1)
	}

	var (
		wg        sync.WaitGroup
		errorsC   int64
		movedC    int64
		askC      int64
		latMu     sync.Mutex
		latency   []time.Duration
		nodeHits  sync.Map // addr -> *int64
		errMu     sync.Mutex
		errSample string
	)
	// recordErr 统计错误并保留第一条错误文本，便于定位（例如 TCC 的 commit pending）。
	recordErr := func(msg string) {
		atomic.AddInt64(&errorsC, 1)
		errMu.Lock()
		if errSample == "" {
			errSample = msg
		}
		errMu.Unlock()
	}
	start := time.Now()
	for w := 0; w < *conns; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			cs := newConnSet()
			defer cs.close()
			local := make([]time.Duration, 0, perWorker)
			// 每个 worker 使用不同的 key 区间，避免所有连接只写同一批 key
			// （否则实际 key 空间会被压缩成 n/c，测不出真实容量）。
			keyBase := workerID * perWorker
			for seq := 0; seq < perWorker; seq += *pipe {
				batch := *pipe
				if seq+batch > perWorker {
					batch = perWorker - seq
				}
				// 按目标节点分组，尽量在每批内做 pipeline。
				groups := make(map[string][]pendingCmd, 4)
				for i := 0; i < batch; i++ {
					args := buildArgs(*op, keys, *msetKeys, keyBase+seq+i, value)
					addr := seed
					if *mode == "cluster" {
						addr = rt.pick(args[len(args)-1])
						if len(args) > 1 {
							// 多 key 命令按第一个 key 路由（服务端内部会做 TCC/转发）。
							addr = rt.pick(args[1])
						}
					}
					groups[addr] = append(groups[addr], pendingCmd{args: args, start: time.Now()})
				}
				for addr, cmds := range groups {
					pc, err := cs.get(addr)
					if err != nil {
						recordErr(err.Error())
						continue
					}
					_ = pc.c.SetDeadline(time.Now().Add(*timeout))
					for _, cmd := range cmds {
						_, _ = pc.bw.Write(encodeCmd(cmd.args...))
					}
					if err := pc.bw.Flush(); err != nil {
						recordErr(err.Error())
						continue
					}
					counter, _ := nodeHits.LoadOrStore(addr, new(int64))
					atomic.AddInt64(counter.(*int64), int64(len(cmds)))
					for _, cmd := range cmds {
						errText, err := readReply(pc.br)
						if err != nil {
							recordErr(err.Error())
							continue
						}
						if errText != "" {
							recordErr(errText)
							if strings.HasPrefix(errText, "MOVED ") {
								atomic.AddInt64(&movedC, 1)
								// 路由过期：刷新一次并重试（只重试一次，避免死循环）。
								if rerr := rt.refresh(); rerr == nil {
									if retryAddr := rt.pick(cmd.args[1]); retryAddr != "" {
										if rpc, rerr := cs.get(retryAddr); rerr == nil {
											_ = rpc.c.SetDeadline(time.Now().Add(*timeout))
											_, _ = rpc.bw.Write(encodeCmd(cmd.args...))
											_ = rpc.bw.Flush()
											if e, rerr := readReply(rpc.br); rerr == nil && e == "" {
												atomic.AddInt64(&errorsC, -1)
											}
										}
									}
								}
							} else if strings.HasPrefix(errText, "ASK ") {
								// 迁移窗口：目标节点需要先收到 ASKING，再执行命令。
								atomic.AddInt64(&askC, 1)
								fields := strings.Fields(errText)
								if len(fields) == 3 {
									if rpc, rerr := cs.get(fields[2]); rerr == nil {
										_ = rpc.c.SetDeadline(time.Now().Add(*timeout))
										_, _ = rpc.bw.Write(encodeCmd("ASKING"))
										_, _ = rpc.bw.Write(encodeCmd(cmd.args...))
										_ = rpc.bw.Flush()
										e1, err1 := readReply(rpc.br) // ASKING -> +OK
										e2, rerr2 := readReply(rpc.br)
										if rerr2 == nil && err1 == nil && e2 == "" && e1 == "" {
											atomic.AddInt64(&errorsC, -1)
										}
									}
								}
							}
							continue
						}
						local = append(local, time.Since(cmd.start))
					}
				}
			}
			latMu.Lock()
			latency = append(latency, local...)
			latMu.Unlock()
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	sort.Slice(latency, func(i, j int) bool { return latency[i] < latency[j] })
	pct := func(p float64) time.Duration {
		if len(latency) == 0 {
			return 0
		}
		idx := int(float64(len(latency)) * p)
		if idx >= len(latency) {
			idx = len(latency) - 1
		}
		return latency[idx]
	}
	qps := float64(len(latency)+int(atomic.LoadInt64(&errorsC))) / elapsed.Seconds()
	fmt.Printf("%-6s mode=%-7s c=%-4d P=%-3d n=%-8d qps=%-9.0f p50=%-11v p99=%-11v err=%-6d moved=%d ask=%d\n",
		*op, *mode, *conns, *pipe, *total, qps, pct(0.50), pct(0.99),
		atomic.LoadInt64(&errorsC), atomic.LoadInt64(&movedC), atomic.LoadInt64(&askC))
	if errSample != "" {
		fmt.Printf("err_sample: %s\n", errSample)
	}
	// 节点分布：帮助确认直连模式是否真的把流量打散到了多个节点。
	var hits []string
	nodeHits.Range(func(k, v interface{}) bool {
		hits = append(hits, fmt.Sprintf("%s=%d", k.(string), atomic.LoadInt64(v.(*int64))))
		return true
	})
	sort.Strings(hits)
	if len(hits) > 0 {
		fmt.Printf("routes: %s\n", strings.Join(hits, " "))
	}
}
