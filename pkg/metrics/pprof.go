// pkg/metrics/pprof.go —— 把 net/http/pprof 挂到内部 metrics 端口
//
// 默认关闭：profile 能读出内存里的业务数据（堆快照含玩家状态），不该
// 在默认配置下对外可达。两种打开方式（「或」关系，任一即可）：
//
//	# 方式一：临时排障，不需要改配置/重启以外的准备
//	PPROF_ENABLE=1 ./bin/game -config configs/game/game-dev.yaml
//
//	# 方式二：配置里长期开启（仅限内网 metrics 端口）
//	metrics:
//	  pprof_enable: true
//	  block_profile_rate: 1        # 排查 channel 阻塞/锁等待
//	  mutex_profile_fraction: 1    # 排查锁竞争
//
// 抓 profile：
//
//	go tool pprof http://127.0.0.1:9102/debug/pprof/profile?seconds=30   # CPU
//	go tool pprof http://127.0.0.1:9102/debug/pprof/heap                # 堆
//	curl 'http://127.0.0.1:9102/debug/pprof/goroutine?debug=2' > goroutines.txt
//
// 为什么不用 import _ "net/http/pprof"：那个包的 init 会把处理器注册到
// DefaultServeMux，等于在进程里凭空多开一组路由；这里显式挂到自己的 mux，
// 谁能访问由监听地址决定，不依赖 http.DefaultServeMux 有没有被别处占用。
package metrics

import (
	"net/http"
	"net/http/pprof"
	"os"
	"runtime"
	"sync/atomic"
)

// pprofOn 由 ConfigureProfiling 注入，表示配置或环境变量是否打开了 pprof。
// 用 atomic.Bool 是因为 pprofEnabled 会在 registerPprof（启动期）被调用，
// 而 ConfigureProfiling 由 bootstrap 在更早的启动阶段调用——读写跨 goroutine。
var pprofOn atomic.Bool

// ConfigureProfiling 注入 pprof 开关与采样率，由 bootstrap.Run 在启动期调用。
//
// 参数 enabled 来自配置；环境变量 PPROF_ENABLE=1 是更强的开关——即便配置为
// false 也打开，这样线上排障不必改配置文件（改配置要走发布流程）。
//
// 采样率只在开启时设置：
//   - blockRate > 0 → runtime.SetBlockProfileRate，让 /debug/pprof/block 有数据；
//   - mutexFrac > 0 → runtime.SetMutexProfileFraction，让 /debug/pprof/mutex 有数据。
//
// 两者传 0 时取默认 1（全采样）：Go 默认都是 0，意味着「pprof 端点开着但
// block/mutex 是空的」——这是最常见的「我开了 pprof 却看不到锁竞争」的根因。
// pprof 一旦打开就是为了排障，直接给可用的采样率，不为难排查的人。
// 采样有开销，所以这条路径只在显式开启 pprof 时走。
func ConfigureProfiling(enabled bool, blockRate, mutexFrac int) {
	on := enabled || os.Getenv("PPROF_ENABLE") == "1"
	pprofOn.Store(on)
	if !on {
		return
	}
	if blockRate <= 0 {
		blockRate = 1
	}
	if mutexFrac <= 0 {
		mutexFrac = 1
	}
	runtime.SetBlockProfileRate(blockRate)
	runtime.SetMutexProfileFraction(mutexFrac)
}

// pprofEnabled 是否开启 profiling 端点。
//
// 除读取配置注入值外，仍直接看一次环境变量：这样即便某进程没走 bootstrap
// （单测、独立 NewServer 的工具），PPROF_ENABLE=1 也照常生效。
func pprofEnabled() bool { return pprofOn.Load() || os.Getenv("PPROF_ENABLE") == "1" }

// registerPprof 注册 pprof 路由（未开启时什么也不做）。
func registerPprof(mux *http.ServeMux) {
	if !pprofEnabled() {
		return
	}
	// Index 覆盖 allocs/block/goroutine/heap/mutex/threadcreate 等子页面
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
}
