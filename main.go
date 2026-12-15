/*
 * 程序入口：启动流程总览
 *   1) 初始化日志
 *   2) 读取配置（环境变量 CONFIG > 工作目录下的 redis.conf > 内置默认值）
 *   3) 构造存储引擎 db（集群 cluster 或 单机 database.Server）
 *   4) 选择网络层（gnet 事件驱动模型 或 std 协程模型）并开始监听
 * 阶段定位：本文件只负责“启动阶段”，请求的真正处理在 redis/server 与 database 中。
 */
package main

import (
	"fmt"
	"net/http"
	_ "net/http/pprof" // 仅当设置 PPROF=1 时通过环境变量开启，见 main()
	"os"
	"strings"
	"sync/atomic"

	"github.com/hdt3213/godis/cluster"
	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/database"
	idatabase "github.com/hdt3213/godis/interface/database"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/metrics"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/server/gnet"
	stdserver "github.com/hdt3213/godis/redis/server/std"
	"github.com/hdt3213/godis/tcp"
)

var banner = `
   ______          ___
  / ____/___  ____/ (_)____
 / / __/ __ \/ __  / / ___/
/ /_/ / /_/ / /_/ / (__  )
\____/\____/\__,_/_/____/
`

// defaultProperties —— 命名含义：内置默认配置。
// 用途：当没有配置文件时使用（注意端口是 6399，不是 redis 的 6379）。
var defaultProperties = &config.ServerProperties{
	Bind:           "0.0.0.0",
	Port:           6399,
	AppendOnly:     false,
	AppendFilename: "appendonly.aof",
	AppendFsync:    "everysec",
	MaxClients:     1000,
	MaxMemory:      0,
	RunID:          utils.RandString(40),
}

func fileExists(filename string) bool {
	info, err := os.Stat(filename)
	return err == nil && !info.IsDir()
}

func main() {
	print(banner)
	// 【可选】性能分析：设置环境变量 PPROF 时暴露 pprof。
	// PPROF=1 默认监听 127.0.0.1:6060；多实例调试时可写 PPROF=127.0.0.1:6061 指定地址。
	// 生产环境默认关闭；排查 CPU/内存/协程问题时再临时开启。
	if pprofEnv := os.Getenv("PPROF"); pprofEnv != "" {
		pprofAddr := "127.0.0.1:6060"
		if strings.Contains(pprofEnv, ":") {
			pprofAddr = pprofEnv
		}
		go func() {
			_ = http.ListenAndServe(pprofAddr, nil)
		}()
	}
	// 【阶段1】初始化日志：输出到 logs/godis-YYYY-MM-DD.log
	logger.Setup(&logger.Settings{
		Path:       "logs",
		Name:       "godis",
		Ext:        "log",
		TimeFormat: "2006-01-02",
	})
	// 【阶段2】读取配置：优先级 CONFIG 环境变量 > ./redis.conf > 内置默认值
	configFilename := os.Getenv("CONFIG")
	if configFilename == "" {
		if fileExists("redis.conf") {
			config.SetupConfig("redis.conf")
		} else {
			config.Properties = defaultProperties
		}
	} else {
		config.SetupConfig(configFilename)
	}
	listenAddr := fmt.Sprintf("%s:%d", config.Properties.Bind, config.Properties.Port)

	// 【可选】Prometheus 指标：配置 metrics-address 后启动 /metrics。
	// 默认不开启，避免无意中把内部状态暴露到公网。
	// 推荐只监听 127.0.0.1，再由 Prometheus 通过内网抓取。
	if addr := config.Properties.MetricsAddr; addr != "" {
		metrics.Enable()
		metrics.MaxClients.Set(int64(config.Properties.MaxClients))
		metrics.MaxMemoryBytes.Set(config.Properties.MaxMemory)
		metrics.Default.GaugeFunc("godis_connected_clients",
			"Number of currently connected clients.",
			func() int64 { return int64(atomic.LoadInt32(&tcp.ClientCounter)) })
		go func() {
			logger.Infof("metrics listening on %s/metrics", addr)
			if err := http.ListenAndServe(addr, metrics.Handler()); err != nil {
				logger.Errorf("metrics server failed: %v", err)
			}
		}()
	}

	// 【阶段3+4】构造存储引擎并选择网络层
	var err error
	if config.Properties.UseGnet {
		// gnet 版：事件驱动 + epoll（选它需要在配置里写 use-gnet yes）
		var db idatabase.DB
		if config.Properties.ClusterEnable {
			db = cluster.MakeCluster() // 集群模式
		} else {
			db = database.NewStandaloneServer() // 单机模式
		}
		server := gnet.NewGnetServer(db)
		err = server.Run(listenAddr)
	} else {
		// std 版：每连接一个 goroutine（默认走这里）
		// MakeHandler 内部同样会根据 cluster-enable 决定用集群还是单机 db
		handler := stdserver.MakeHandler()
		err = stdserver.Serve(listenAddr, handler)
	}
	if err != nil {
		logger.Errorf("start server failed: %v", err)
	}
}
