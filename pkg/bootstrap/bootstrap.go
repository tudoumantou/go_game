// Package bootstrap 进程启动样板：配置 → 日志 → 信号 → 组装 → 启动 → 关闭。
//
// # 为什么要有这个包
//
// 六个进程（gateway/login/game/center/cross/map）的 main.go 曾是同一个模板
// 抄了六遍，共 617 行，其中五份是 92±2 行的近似复制：默认 logger → 加载
// 配置 → 按配置级别重建 logger → signal.NotifyContext → 组装 → Start 阻塞
// → 关掉信号 → 用总超时驱动 Shutdown。差异只有三个字段：服务名、默认配置
// 路径、构造函数。
//
// 这不是「重复得难看」的审美问题，而是**会漏**：第 6 份（map）在抄的时候
// 漏掉了 metrics 接入（没有 metrics.Init / metrics.NewServer），于是它在
// Prometheus 里不存在，且没有任何地方会报错。复制粘贴的失效方式就是安静地
// 少一行。
//
// # 启动顺序为什么是这个顺序
//
//   - 先用默认 logger：cfg.Log.Level 要等配置加载后才能读，此前的日志只能
//     按默认级别输出。配置加载失败要能看到「哪一步失败」，所以第一步就得有
//     能用的日志器。
//   - 配置失败直接退出：没有配置，后续步骤都无从谈起，且此刻尚无资源需要
//     清理（没有 defer 会因为 os.Exit 被跳过而泄漏）。
//   - 信号 ctx 即进程生命周期：Start 内部监听它退出阻塞，随后进入关闭编排。
//   - 关闭用**新的** Background ctx：继承已取消的 ctx 会让所有关闭步骤立刻
//     超时——关闭流程需要一份独立且仍然有效的超时预算。
//
// # 关闭预算
//
// 配置里的 shutdown.total_timeout 优先；没配就用 Options.ShutdownBudget；
// 都没有则 60s。这个预算必须覆盖「Actor 排空 + flusher 落库 + Kafka 刷出」
// 的完整链路，具体由各服务的 Shutdown（pkg/shutdown.Manager）内部按阶段分解。
package bootstrap

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"game_study/pkg/config"
	"game_study/pkg/log"
	"game_study/pkg/metrics"
	"game_study/pkg/trace/otelx"
)

// defaultShutdownBudget 未配置且未指定时的关闭总预算。
//
// 60s 的依据：滚动发布窗口通常按分钟计，60s 足够让 Actor 排空 + flusher
// 落库 + Kafka 刷出跑完；再长会让 K8s 的 terminationGracePeriod 先到，
// 进程被 SIGKILL，等于关闭流程白做。
const defaultShutdownBudget = 60 * time.Second

// Server 各服务必须满足的生命周期契约。
//
// # Start 的返回值
//
// Start 阻塞到关闭信号到达，**正常关闭必须返回 nil**；只有「启动失败」
// 才返回 error。这条契约不是风格问题：调用方按它决定「立刻退出」还是
// 「继续执行关服编排」——返回 ctx.Err() 会让一次 SIGTERM 变成「启动失败」，
// 于是 Shutdown（排空、落库、关组件）整个被跳过。
//
// 六个服务原先都写成了 `<-ctx.Done(); return ctx.Err()`，配上一份
// `if err != nil { os.Exit(1) }` 的 main，结果是：**优雅关闭从未被触发过**。
// 关服相关的能力（Actor 排空、flusher 落库、房间兜底结算）只在单测里跑过。
//
// # Shutdown 的调用时机
//
// Start 返回之后调用。正常关闭与「关闭期间出错」两种情况都会调，
// 后者用 errors.Join 把两边的错误一起上报。
type Server interface {
	Start(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

// Options 启动参数。差异只有这三个字段，其余全在本包。
type Options struct {
	// Name 服务名：日志的固定字段、metrics 的 service 标签。
	Name string
	// DefaultConfig -config 的默认值（各环境的实际路径由部署参数覆盖）。
	DefaultConfig string
	// Version 由 -ldflags "-X main.version=..." 注入，必须由各 main 自己
	// 持有这个变量（-X 只能改写本包的字符串变量）。
	Version string
	// ShutdownBudget 兜底关闭预算；0 取 60s。配置里的 shutdown.total_timeout
	// 优先级更高。
	ShutdownBudget time.Duration
	// Build 组装服务器。logger 已是按配置级别重建过的那一个，直接拿去用。
	Build func(cfg *config.Config, logger *log.Logger) (Server, error)
}

// Run 执行完整的进程生命周期，直到收到 SIGINT/SIGTERM 并完成关闭。
//
// 任何一步失败都以非零码退出：启动失败、关闭失败（含关闭预算耗尽）都算。
// 关闭失败必须体现在退出码上——「保存失败」被一行 Warn 掩盖是事故模式。
func Run(opts Options) {
	// 用独立 FlagSet 而不是全局 flag：全局 flag 在测试里重复注册会 panic，
	// 而这个包理应是可测的（Run 的失败路径靠 os.Exit，但参数解析不该也是）。
	fs := flag.NewFlagSet(opts.Name, flag.ExitOnError)
	configPath := fs.String("config", opts.DefaultConfig, "配置文件路径")
	_ = fs.Parse(os.Args[1:])

	logger := log.New(opts.Name)
	logger.Info(opts.Name+" server starting", "version", opts.Version, "config", *configPath)

	cfg, err := config.Load(*configPath)
	if err != nil {
		logger.Error("load config failed", "err", err)
		os.Exit(1)
	}
	// 配置加载成功后按配置级别重建：之前的日志只用于「配置为什么没加载成功」。
	logger = log.New(opts.Name, log.WithLevel(cfg.Log.Level))
	logger.Info("config loaded", "name", cfg.Server.Name, "env", cfg.Server.Env)

	// 进程级 panic 兜底：Build/Start/Shutdown 调用栈里逃逸的 panic 会在这里
	// 被打成结构化日志（含堆栈）后以退出码 2 结束——区别于普通失败的 1，
	// 让 supervisor / K8s 能从退出码区分「崩了」和「主动失败」。
	// 注意 recover 只覆盖本 goroutine：Actor 内自起 goroutine 的 panic 仍会
	// 直接挂进程，那类要靠各 goroutine 自己 recover（actor 分片已做）。
	defer guardPanic(logger, os.Exit)()

	// 诊断开关：pprof 端点 + block/mutex 采样率。放在 Build 之前——
	// 各服务的 NewServer 会调 registerPprof 读这个开关，必须先注入。
	// PPROF_ENABLE=1 环境变量可覆盖配置（排障时不必改配置文件）。
	metrics.ConfigureProfiling(cfg.Metrics.PprofEnable,
		cfg.Metrics.BlockProfileRate, cfg.Metrics.MutexProfileFraction)

	// 链路 SDK：未配置时 noop（pkg/trace 的打点 API 照常可用）。失败只告警——
	// 可观测性不是业务前提，不该因为采集端不可达就拒绝启动游戏服。
	serviceName := cfg.Trace.ServiceName
	if serviceName == "" {
		serviceName = cfg.Server.Name
	}
	shutdownTrace, err := otelx.Init(context.Background(), otelx.Config{
		Enabled:     cfg.Trace.Enabled,
		Endpoint:    cfg.Trace.Endpoint,
		ServiceName: serviceName,
		SampleRatio: cfg.Trace.SampleRatio,
	})
	if err != nil {
		logger.Warn("otel init failed, tracing disabled", "err", err)
	} else {
		logger.Info("otel initialized", "endpoint", cfg.Trace.Endpoint, "enabled", cfg.Trace.Enabled)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	srv, err := opts.Build(cfg, logger)
	if err != nil {
		logger.Error("build server failed", "err", err)
		os.Exit(1)
	}
	// 诊断入口写进启动日志：出问题时第一件事是知道去哪抓 profile。
	// pprof 是否可达由环境变量/配置决定，这里如实反映，避免排查时对着
	// 一个 404 的 /debug/pprof 页面发呆。
	pprofState := "off"
	if os.Getenv("PPROF_ENABLE") == "1" || cfg.Metrics.PprofEnable {
		pprofState = "on"
	}
	logger.Info(opts.Name+" bootstrap done, starting",
		"listen", listenAddr(cfg),
		"metrics", cfg.Metrics.Addr, "pprof", pprofState)

	// Start 阻塞至 ctx 取消（正常，返回 nil）或启动失败（返回错误）。
	startErr := srv.Start(ctx)
	if startErr != nil && ctx.Err() != nil && errors.Is(startErr, context.Canceled) {
		// 防御：契约要求正常关闭返回 nil，但哪怕某个服务写成 ctx.Err()，
		// 也不该让 SIGTERM 变成「启动失败」而跳过后面的关服编排。
		startErr = nil
	}
	if startErr != nil && ctx.Err() == nil {
		// 启动失败：没有「已就绪的组件」可关闭，立即退出。
		// 走到这里说明错误发生在信号之前，与关服流程无关。
		logger.Error("server start failed", "err", startErr)
		os.Exit(1)
	}
	if startErr != nil {
		// 关闭期间 Start 返回错误（例如排空时的写入失败）：仍要走完 Shutdown，
		// 让剩下的阶段有机会收尾，最后由退出码体现。
		logger.Warn("server exited with error during shutdown", "err", startErr)
	}
	logger.Info("shutdown signal received")

	budget := opts.ShutdownBudget
	if budget <= 0 {
		budget = defaultShutdownBudget
	}
	if d, err := config.ParseDuration(cfg.Shutdown.TotalTimeout); err == nil && d > 0 {
		budget = d
	}
	// Background 而非继承已取消的 ctx：关闭需要独立的有效预算。
	shutdownCtx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()

	shutdownErr := srv.Shutdown(shutdownCtx)
	// 最后 flush 剩余 span：业务 Shutdown 里产生的 span 也要能上报。
	if shutdownTrace != nil {
		if err := shutdownTrace(shutdownCtx); err != nil {
			logger.Warn("otel shutdown failed", "err", err)
		}
	}
	if err := errors.Join(startErr, shutdownErr); err != nil {
		logger.Error("shutdown failed", "err", err)
		os.Exit(1)
	}
	logger.Info(opts.Name + " server stopped")
}

// listenAddr 取「这个进程的业务监听地址」用于启动日志。
//
// 三类服务各用一个字段：网关听 TCP（客户端长连接）、其余听 gRPC
// （login 听 HTTP）。顺序把 TCP 与 gRPC 排在 HTTP 之前，是因为 HTTP 在
// 网关/地图这类进程里只是运维端口（/healthz、/status），它开着不代表
// 业务可连——日志里报运维端口会让人以为服务已对外。
// 全空时返回 "-"：留空会让人误以为没有监听。
func listenAddr(cfg *config.Config) string {
	for _, a := range []string{cfg.Server.TCPAddr, cfg.Server.GRPCAddr, cfg.Server.HTTPAddr} {
		if a != "" {
			return a
		}
	}
	return "-"
}

// guardPanic 返回用于 defer 的 panic 兜底函数。
//
// 写成「返回闭包」而非直接 defer recover，是为了把退出动作注入（exit）——
// 测试里传一个记录退出码的假函数，就不必真的 os.Exit 杀掉测试进程。
//
// 生产传入 os.Exit：捕获后先打结构化日志（panic 值 + 完整堆栈），Sync 后
// 以退出码 2 结束。退出码 2 与常规失败的 1 区分开，supervisor / K8s 据此
// 判断是「进程崩溃」还是「有序失败」。
//
// 边界：recover 只作用于调用 defer 的那个 goroutine。Actor 分片内部另有
// recover（见 pkg/actor 的 shard.process），本兜底覆盖的是主 goroutine 上
// Build / Start / Shutdown 调用栈里逃逸的 panic。
func guardPanic(logger *log.Logger, exit func(int)) func() {
	return func() {
		r := recover()
		if r == nil {
			return
		}
		logger.Error("FATAL: unrecovered panic",
			"panic", fmt.Sprint(r), "stack", string(debug.Stack()))
		_ = logger.Sync()
		exit(2)
	}
}
