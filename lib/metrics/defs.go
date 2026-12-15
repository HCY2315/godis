// defs.go：全局指标定义。业务代码直接引用这些变量做埋点。
package metrics

// 命令级指标（按命令名区分）。
var (
	// CommandsTotal 命令执行总数（含内部转发到本节点的命令）。
	CommandsTotal = Default.CounterVec(
		"godis_commands_total",
		"Total number of commands executed, by command name.",
		"cmd")
	// CommandErrorsTotal 返回错误回复的命令数。
	CommandErrorsTotal = Default.CounterVec(
		"godis_command_errors_total",
		"Total number of commands that returned an error reply, by command name.",
		"cmd")
	// CommandDurationSeconds 命令执行耗时（从进入 Exec 到生成回复）。
	//
	// 注意：包含命令执行本身，不包含网络读写；跨节点代理命令会包含转发 RPC 时间。
	CommandDurationSeconds = Default.HistogramVec(
		"godis_command_duration_seconds",
		"Command execution latency in seconds, by command name.",
		"cmd",
		[]float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5})
)

// 写入保护相关。
var (
	// WriteRejectedTotal 执行前被拒绝的写命令（reason: no_replicas / oom / fencing）。
	WriteRejectedTotal = Default.CounterVec(
		"godis_write_rejected_total",
		"Write commands rejected before execution, by reason.",
		"reason")
	// WaitTotal WAIT 调用次数。
	WaitTotal = Default.Counter(
		"godis_wait_total",
		"Total number of WAIT calls.")
	// WaitTimeoutTotal 未达到要求副本数的 WAIT 次数（超时或提前返回）。
	WaitTimeoutTotal = Default.Counter(
		"godis_wait_timeout_total",
		"Total number of WAIT calls that did not reach the requested replica count.")
)

// 复制相关（由 Server 注册为 GaugeFunc）。
var (
	ReplicationConnectedSlaves = Default.Gauge(
		"godis_replication_connected_slaves",
		"Number of online replicas (master view).")
	ReplicationRoleMaster = Default.Gauge(
		"godis_replication_role_master",
		"1 if this node is a master, 0 if it is a replica.")
	MasterReplOffset = Default.Gauge(
		"godis_master_repl_offset",
		"Current replication offset produced by this node.")
	ReplicationMaxLagSeconds = Default.Gauge(
		"godis_replication_max_lag_seconds",
		"Maximum lag among online replicas, in seconds.")
)

// 通用运行时/配置。
var (
	MaxClients = Default.Gauge(
		"godis_max_clients",
		"Configured maxclients (0 means unlimited).")
	MaxMemoryBytes = Default.Gauge(
		"godis_maxmemory_bytes",
		"Configured maxmemory in bytes (0 means unlimited).")
	MemoryOverLimit = Default.Gauge(
		"godis_memory_over_limit",
		"1 if used memory is above maxmemory and writes are being rejected.")
	EvictedKeysTotal = Default.Counter(
		"godis_evicted_keys_total",
		"Total number of keys evicted due to maxmemory policy.")
	KeysTotal = Default.Gauge(
		"godis_keys",
		"Total number of keys across all databases.")
	AOFEnabled = Default.Gauge(
		"godis_aof_enabled",
		"1 if AOF persistence is enabled, otherwise 0.")
	AOFSizeBytes = Default.Gauge(
		"godis_aof_size_bytes",
		"Current append-only file size in bytes.")
	AOFBaseSizeBytes = Default.Gauge(
		"godis_aof_base_size_bytes",
		"AOF size at last rewrite/startup, used as auto-rewrite baseline.")
	AOFRewriteTotal = Default.Counter(
		"godis_aof_rewrite_total",
		"Total number of successful AOF rewrites.")
	AOFRewriteFailuresTotal = Default.Counter(
		"godis_aof_rewrite_failures_total",
		"Total number of failed AOF rewrites.")
	AOFRewriteInProgress = Default.Gauge(
		"godis_aof_rewrite_in_progress",
		"1 if an AOF rewrite is currently running.")
)

// 集群相关。
var (
	ClusterTccPending = Default.Gauge(
		"godis_cluster_tcc_pending",
		"Number of TCC decisions that are not finished yet.")
	ClusterTccDecisionsTotal = Default.Counter(
		"godis_cluster_tcc_decisions_total",
		"Total number of TCC commit decisions persisted to Raft.")
	ClusterTccRecoveredTotal = Default.Counter(
		"godis_cluster_tcc_recovered_total",
		"Total number of TCC transactions completed by the recovery loop.")
	ClusterTccRecoveryFailuresTotal = Default.Counter(
		"godis_cluster_tcc_recovery_failures_total",
		"Total number of failed recovery attempts (commit RPC errors).")
	ClusterMovedTotal = Default.Counter(
		"godis_cluster_moved_total",
		"Total number of MOVED redirects returned to clients.")
	ClusterAskTotal = Default.Counter(
		"godis_cluster_ask_total",
		"Total number of ASK redirects returned to clients.")
	ClusterTryAgainTotal = Default.Counter(
		"godis_cluster_tryagain_total",
		"Total number of TRYAGAIN replies returned to clients.")
	ClusterCrossSlotTotal = Default.Counter(
		"godis_cluster_crossslot_total",
		"Total number of CROSSSLOT errors returned to clients.")
	ClusterFencingRejectedTotal = Default.Counter(
		"godis_cluster_fencing_rejected_total",
		"Total number of writes rejected by the cluster fencing guard.")
	ClusterRaftIsLeader = Default.Gauge(
		"godis_cluster_raft_is_leader",
		"1 if this node is the Raft leader, otherwise 0.")
	ClusterMigratingTasks = Default.Gauge(
		"godis_cluster_migrating_tasks",
		"Number of slot migration tasks in progress.")
	ClusterDraining = Default.Gauge(
		"godis_cluster_draining",
		"1 if a manual decommission is in progress.")
)
