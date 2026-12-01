// internal/game/server_start.go —— 启动装配：Start 的每一步一个方法
//
// 为什么拆出来：Start 原本 320 行平铺，读者要一路滚到底才知道「服务是怎么
// 长出来的」。拆成「一步一个方法」后，Start 本身是启动顺序的目录。
//
// 三处**不能调换**的依赖：
//   - 中心服客户端在 Actor 系统之前：actor.Config.Remote 引用它（P0 跨节点）
//   - 场景管理器在模块注册之前：scene 模块要拿它转发协议
//   - 跨服池在 battle 模块之前：battle 依赖它透传战斗
package game

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	gamecenter "game_study/internal/game/center"
	gamecross "game_study/internal/game/cross"
	"game_study/internal/game/module"
	"game_study/internal/game/module/activity"
	"game_study/internal/game/module/attr"
	"game_study/internal/game/module/bag"
	"game_study/internal/game/module/battle"
	"game_study/internal/game/module/chat"
	"game_study/internal/game/module/copy"
	"game_study/internal/game/module/crossplay"
	"game_study/internal/game/module/equip"
	"game_study/internal/game/module/friend"
	"game_study/internal/game/module/guild"
	"game_study/internal/game/module/item"
	"game_study/internal/game/module/loginreward"
	"game_study/internal/game/module/mail"
	"game_study/internal/game/module/partner"
	"game_study/internal/game/module/profile"
	"game_study/internal/game/module/quest"
	rankmodule "game_study/internal/game/module/rank"
	scenemod "game_study/internal/game/module/scene"
	seatmod "game_study/internal/game/module/seat"
	"game_study/internal/game/module/shop"
	"game_study/internal/game/module/signin"
	"game_study/internal/game/module/skill"
	"game_study/internal/game/module/team"
	gamemq "game_study/internal/game/mq"
	"game_study/internal/game/player"
	gameremote "game_study/internal/game/remote"
	"game_study/internal/game/rpc"
	"game_study/internal/game/scene"
	"game_study/internal/game/seat"
	"game_study/internal/game/service"
	"game_study/pkg/actor"
	"game_study/pkg/cache"
	"game_study/pkg/config"
	"game_study/pkg/db"
	"game_study/pkg/flush"
	"game_study/pkg/gamedata"
	"game_study/pkg/metrics"
	pkgmq "game_study/pkg/mq"
	"game_study/pkg/natsx"
	"game_study/pkg/ratelimit"
	gameetcd "game_study/pkg/registry/etcd"
	rpcpkg "game_study/pkg/rpc"
	"game_study/pkg/writebehind"

	internalv2 "game_study/pkg/pb/internalv2"
)

// ---- 启动装配：每一步一个方法，Start 本身就是启动顺序的目录 ----

// startMetrics 起指标服务（/metrics、/healthz、/readyz）。
func (s *Server) startMetrics() error {
	// 指标（20.3）：注册服务名 + 起 /metrics、/healthz、/readyz
	if s.cfg.Metrics.Enable {
		metrics.Init(s.cfg.Server.Name)
		mSrv, err := metrics.NewServer(s.cfg.Metrics.Addr, s.readiness)
		if err != nil {
			return fmt.Errorf("metrics server: %w", err)
		}
		mSrv.Start()
		s.metricsSrv = mSrv
		s.logger.Info("metrics server started", "addr", mSrv.Addr())
	}
	return nil
}

// startGameDataWatch 起配置表热更（R16）。
//
// 两条通道并存，职责不同：
//
//   - 目录监听（gamedata.watch=true）：无人值守，运维/工具把 JSON 放进去即生效；
//   - SIGHUP 手动触发：inotify 在容器 bind mount / NFS 上会丢事件，且运维
//     常常没法改文件（配置在只读挂载或由 sidecar 下发）。发一次 SIGHUP 是
//     「重新读一遍目录」的标准手法，不依赖任何文件系统特性。
//
// 为什么热更不能失败退出：配置表是「运行期可替换的数据」，不是启动依赖。
// 目录写错/不存在应当降级为「不热更」并留下告警，而不是让整个游戏服起不来
// ——那会把一次运维失误放大成一次停服。
func (s *Server) startGameDataWatch() {
	dir := s.cfg.GameData.Dir
	if dir == "" {
		// 未配置 = 不热更，用编译期内嵌快照。见 GameDataConfig 的默认值说明。
		return
	}

	if s.cfg.GameData.Watch {
		go func() {
			err := gamedata.Watch(s.runCtx, gamedata.WatchOptions{
				Dir:      dir,
				Debounce: parseDurationOr(s.cfg.GameData.Debounce, gamedata.DefaultDebounce),
				Logger:   s.logger,
				OnReload: func(_ string, took time.Duration) {
					metrics.GameDataReload("ok", took)
				},
				OnError: func(error) {
					// 失败时快照不变（LoadDir 保证），这里只记指标。
					// 耗时不观测：失败路径的耗时没有比较意义。
					metrics.GameDataReload("fail", 0)
				},
			})
			if err != nil {
				s.logger.Warn("gamedata watcher unavailable, falling back to SIGHUP",
					"dir", dir, "err", err)
			}
		}()
	} else {
		s.logger.Info("gamedata watch disabled, SIGHUP reload only", "dir", dir)
	}

	// SIGHUP：默认动作是终止进程，这里接管成「重载配置表」。
	// 不接管的话，运维一次误发的 SIGHUP 就是一次停服。
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGHUP)
	go func() {
		defer signal.Stop(sigCh)
		for {
			select {
			case <-s.runCtx.Done():
				return
			case <-sigCh:
				start := time.Now()
				version, err := gamedata.LoadDir(dir)
				if err != nil {
					metrics.GameDataReload("fail", 0)
					s.logger.Warn("gamedata reload (SIGHUP) failed, keeping current snapshot",
						"dir", dir, "err", err)
					continue
				}
				metrics.GameDataReload("ok", time.Since(start))
				s.logger.Info("gamedata reloaded (SIGHUP)", "dir", dir, "version", version)
			}
		}
	}()
}

// startRoleOutbox 起角色索引 outbox 投递协程（R17）。
//
// 放在消费者之后启动：两者都是「向外部系统发消息」的方向，且都不依赖
// Actor——创角发生在玩家登录之前，那时还没有 Actor 可依赖。
//
// 缺任一依赖就静默跳过（而非启动失败）：
//   - 无 DB：创角服务本身没建（initMySQL 已跳过），没有行可投；
//   - 无 Kafka：单服部署下登录服与游戏服同机，选角可以不跨进程，
//     outbox 行留着，等配上 Kafka 重启后由首轮补投。
func (s *Server) startRoleOutbox() {
	if s.database == nil || s.producer == nil {
		return
	}
	s.roleOutbox = gamemq.NewRoleOutboxDispatcher(s.database, s.producer, s.logger)
	go func() {
		if err := s.roleOutbox.Run(s.runCtx); err != nil {
			s.logger.Error("role outbox dispatcher stopped", "err", err)
		}
	}()
}

// initMySQL 连业务库；未配 DSN 时整体跳过（单测/演示模式）。
func (s *Server) initMySQL() error {
	// ① MySQL（业务库）
	if s.cfg.MySQL.DSN != "" {
		database, err := db.New(db.Config{
			DSN:     s.cfg.MySQL.DSN,
			MaxOpen: s.cfg.MySQL.MaxOpenConns,
			MaxIdle: s.cfg.MySQL.MaxIdleConns,
		})
		if err != nil {
			return fmt.Errorf("mysql: %w", err)
		}
		s.database = database
		s.repo = player.NewRepository(database)
		// 创角服务只依赖持久化契约：SQL 与驱动在 player.RoleStore 内部，
		// service 层不再持有 *db.DB（本轮整改的边界）
		// serverID 随创角事件进 outbox，是选角列表区分区服的唯一依据
		s.roleSvc = service.NewRoleService(
			player.NewRoleStore(database, s.cfg.Server.ID), s.logger)
		if s.cfg.Server.ID <= 0 {
			// 不阻断启动：单区/开发环境没有区服概念，server_id=0 也能用；
			// 但多区共用一个登录服时，0 会让所有区的角色在选角界面无法区分，
			// 所以这里必须显式提醒（配置项 server.id）。
			s.logger.Warn("server.id not set, user_role.server_id will be 0",
				"name", s.cfg.Server.Name)
		}
	}
	return nil
}

// initRedis 连 Redis 并装配快照存储、在线状态、去重器。
//
// 返回去重器：未配 Redis 时是 Noop（消费侧「至少一次」，由业务幂等兜底）。
func (s *Server) initRedis() (pkgmq.Deduper, error) {
	// ② Redis（在线状态 / 幂等 / 离线暂存）
	var deduper pkgmq.Deduper = pkgmq.NoopDeduper{}
	// 默认不去重：未配 Redis 时消费侧退化为「至少一次」投递，由业务幂等兜底；
	// 配上 Redis 才换成 SETNX 去重（R1.4「死信成功才提交」规则的前提）。
	if len(s.cfg.Redis.Addrs) > 0 {
		redisClient, err := cache.New(cache.RedisConfig{
			Addrs:    s.cfg.Redis.Addrs,
			Password: s.cfg.Redis.Password,
			DB:       s.cfg.Redis.DB,
			PoolSize: s.cfg.Redis.PoolSize,
			MinIdle:  s.cfg.Redis.MinIdleConn,
			Breaker: cache.BreakerOptions{
				Threshold: s.cfg.Redis.CircuitBreaker.Threshold,
				Cooldown:  s.cfg.Redis.CircuitBreaker.CooldownDuration(),
				Probes:    s.cfg.Redis.CircuitBreaker.Probes,
			},
		})
		if err != nil {
			return nil, fmt.Errorf("redis: %w", err)
		}
		s.redis = redisClient
		if s.repo != nil {
			s.cacheStore = writebehind.NewStore(redisClient.GetClient())
			s.repo.SetCache(s.cacheStore)
			// 副本异步回写（R14）：常规消息只入队、不等 RTT；
			// 定时器按 replica.interval 批量刷，下线/关服走 Flush 强刷。
			s.replica = writebehind.NewReplica(s.cacheStore, writebehind.ReplicaConfig{
				Interval:    parseDurationOr(s.cfg.Replica.Interval, 0),
				MaxBatch:    s.cfg.Replica.MaxBatch,
				MaxPending:  s.cfg.Replica.MaxPending,
				MaxAttempts: s.cfg.Replica.MaxAttempts,
			}, s.logger)
			s.repo.SetReplica(s.replica)
			s.replica.Start(s.runCtx)
		}
		s.presence = cache.NewPresence(redisClient.GetClient())
		deduper = cache.NewRedisDeduper(redisClient.GetClient())
	}
	return deduper, nil
}

// parseDurationOr 解析配置里的时长；空串/非法值回落 fallback（0 = 组件默认）。
//
// 为什么不像其它地方那样忽略错误：replica.interval 写错时，静默回落到默认
// 200ms 是可接受且安全的；但「日志里一个字都没有」就难排查了，所以留一条
// Warn（详见调用方）。
func parseDurationOr(raw string, fallback time.Duration) time.Duration {
	if raw == "" {
		return fallback
	}
	d, err := config.ParseDuration(raw)
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}

// initIDTable 建 ID 表（12.5）：Redis + MySQL 都可用才建。
func (s *Server) initIDTable() {
	// ②' ID 表（12.5）：Redis + MySQL 都可用才建。
	// 构建在后台进行：ready 未置位期间所有存在性判断回落 DB，服务可正常启动。
	if s.database != nil && s.redis != nil {
		s.idTable = cache.NewIDTable(s.redis.GetClient(), s.database.DB)
		// 分页大小来自 idtab.build_page_size（此前配了不生效，构建固定用
		// 组件默认 5000）。只在正数时设置：SetPageSize 对 <=0 是忽略，
		// 但显式判断让「配 0 会怎样」在装配处就能读懂。
		if ps := s.cfg.IDTab.BuildPageSize; ps > 0 {
			s.idTable.SetPageSize(int64(ps))
		}
		if s.roleSvc != nil {
			s.roleSvc.SetIDTable(s.idTable)
		}
		// 三个后台 goroutine 的退出都只依赖 runCtx：Start 返回前 started
		// 未置位时 defer 会 cancel 掉它们，不会泄漏；两个维护循环的骨架
		// 在 pkg/periodic（见 maintainIDTables/cleanIDTableOrphans）。
		go s.buildIDTables(s.runCtx)
		go s.maintainIDTables(s.runCtx)
		go s.cleanIDTableOrphans(s.runCtx)
	}
}

// initOwnerIndex 建归属索引（缓存架构设计 §3）：按 idtab.mappings 声明。
//
// 这里只建「配置里写了 by 的那些」。模块声明的索引在模块注册之后由
// attachOwnerIndexes 补齐——两处声明合并成 s.indexMappings，构建与对账
// 都遍历合并后的那一份。
//
// 构建 goroutine 不在这里起（原先在这里）：那时模块还没注册、声明还没
// 收集，先起的构建会漏掉模块声明的索引。挪到 attachOwnerIndexes。
func (s *Server) initOwnerIndex() {
	if s.database == nil || s.redis == nil {
		return
	}
	s.indexMappings = append(s.indexMappings, s.cfg.IDTab.Mappings...)
	for _, m := range s.cfg.IDTab.Mappings {
		if m.By == "" {
			continue // 纯整表预热：没有归属列可索引
		}
		if s.ownerIdx == nil {
			s.ownerIdx = make(map[string]*cache.OwnerIndex, len(s.cfg.IDTab.Mappings))
		}
		s.ownerIdx[m.Table] = cache.NewOwnerIndex(
			s.redis.GetClient(), s.database.DB, m.Table, m.By, m.Key)
	}
}

// attachOwnerIndexes 收集模块声明的归属索引、补齐并注入，然后启动构建与对账。
//
// 必须在 initModules 之后调用：声明在模块实例上（module.IndexDeclarer），
// 实例注册进 Registry 才拿得到。
//
// 为什么要合并 yaml 与代码两个来源，而不是只留一个：
//   - yaml 里有 preload_all 这类「部署相关」的声明，代码不该知道要不要预热；
//   - 而「这张表要走归属索引」是业务事实，写在代码里才不会漏——漏配 yaml
//     时模块静默回落 SQL，服务照跑、性能掉一半、日志一个字都没有。
func (s *Server) attachOwnerIndexes() {
	if s.database != nil && s.redis != nil {
		for _, m := range s.modules.All() {
			decl, ok := m.(module.IndexDeclarer)
			if !ok {
				continue
			}
			for _, spec := range decl.IndexSpecs() {
				oi, existed := s.ownerIdx[spec.Table]
				if !existed {
					oi = cache.NewOwnerIndex(
						s.redis.GetClient(), s.database.DB, spec.Table, spec.By, spec.Key)
					if s.ownerIdx == nil {
						s.ownerIdx = make(map[string]*cache.OwnerIndex, 4)
					}
					s.ownerIdx[spec.Table] = oi
					s.indexMappings = append(s.indexMappings, config.CacheMapping{
						Table: spec.Table, By: spec.By, Key: spec.Key,
					})
					// 配置漏了但代码要用：补建并留痕。这条 Info 是「该去补
					// yaml 了」的唯一提示，删掉它就等于让漏配重新变成静默。
					s.logger.Info("owner index declared by module", "module", m.Name(), "table", spec.Table)
				}
				if inj, ok := m.(module.IndexInjector); ok {
					inj.AttachIndex(spec.Table, oi)
				}
			}
		}
	}

	if len(s.indexMappings) == 0 {
		return
	}
	// 与 ID 表同一份分页配置：两处都是「一次性全表扫 + 写 Redis」，
	// 分页大小影响的是构建期的内存峰值与单批 RT，配一个值管两处比
	// 让运维猜「另一个在哪配」更好。
	if ps := s.cfg.IDTab.BuildPageSize; ps > 0 {
		for _, oi := range s.ownerIdx {
			oi.SetPageSize(int64(ps))
		}
	}
	go s.buildOwnerIndexes(s.runCtx)
	go s.maintainOwnerIndexes(s.runCtx)
}

// initCenterClient 建中心服客户端（P8 匹配 + P0 跨节点投递）。
//
// 必须在 Actor 系统之前：actor.Config.Remote 引用它。
func (s *Server) initCenterClient() {
	// ② 中心服客户端（P8 + P0）：匹配与全服业务；跨节点投递走 NATS，不过它。
	// 建在 Actor 系统之前——各模块与中心服 Handler 依赖它。
	// 未配置则 battle 降级为本服匹配；远程投递依赖 NATS，与它无关。
	if s.cfg.Center.Addr != "" {
		s.centerCli = gamecenter.NewClient(s.cfg.Server.Name, s.cfg.Center.Addr, centerHandler{srv: s}, s.logger)
		// 区服编号必须在首次 Register 之前设好：中心服靠它建立
		// server_id → node_id 的反查，跨服玩法的按服下发全依赖这条映射。
		s.centerCli.SetServerID(s.cfg.Server.ID)
		// 出向 Unary RPC 熔断（报名/排名查询）；未配走默认参数。
		s.centerCli.SetBreaker(gamecenter.BreakerOptionsFrom(s.cfg.Center.Breaker))
		// 方法级超时：报名/榜单各自预算。空配置归一化成默认 3s。
		s.centerCli.SetTimeouts(gamecenter.RPCTimeoutConfig{
			CrossEnroll: s.cfg.Center.Timeout.CrossEnrollDuration(),
			QueryRank:   s.cfg.Center.Timeout.QueryRankDuration(),
		})
	}
}

// initActorSystem 建 Actor 系统。
//
// NodeID/Remote（P0 跨节点）：NodeID 是本节点标识；Remote 非 nil 时远程 PID
// 经 NATS 直达投递。未配 NATS 时不设 Remote——远程 PID 按本地找，找不到报错，
// 与单机部署行为一致（宁可显式失败，不静默丢消息）。
func (s *Server) initActorSystem() error {
	// ③ Actor 系统 + 模块
	//
	// NodeID/Remote（P0 跨节点）：NodeID 是本节点标识（Send 据此判断
	// 目标是否远程）；Remote 非 nil 时远程 PID 经 NATS 直达投递。
	// 未配 NATS 时不设 Remote——远程 PID 按本地找，找不到报错，
	// 与单机部署行为一致（宁可显式失败，不静默丢消息）。
	actorCfg := actor.Config{
		ShardCount:  s.cfg.Actor.ShardCount,
		MailboxSize: s.cfg.Actor.MailboxSize,
		Logger:      s.logger, // panic 恢复时记录堆栈（不再静默吞掉）
		NodeID:      s.cfg.Server.Name,
	}
	// Remote 仅 NATS 直达：relayAccessor 动态读稍后建连的 natsBus，
	// 不依赖装配时序。未配 NATS 时保持 Remote=nil，远程 PID 按本地找、
	// 找不到报错，与单机部署行为一致；不经中心服降级。
	if s.cfg.Nats.URL != "" {
		actorCfg.Remote = gameremote.NewSender(
			relayAccessor{srv: s}, s.cfg.Server.Name, s.logger)
	}
	s.actorSys = actor.NewSystem(actorCfg)
	s.actorSys.Start(s.runCtx)
	return nil
}

// initScenes 拉起场景 Actor（数量由配置决定）。
//
// Boot 会校验配置（宽高/格宽/人数上限必须为正），非法配置直接启动失败。
func (s *Server) initScenes() error {
	// 场景 Actor：数量由配置决定，启动期一次性拉起。
	// Boot 会校验配置（宽高/格宽/人数上限必须为正），非法配置直接启动失败。
	s.sceneMgr = scene.NewManager(s.actorSys, s.logger)
	if err := s.sceneMgr.Boot(); err != nil {
		return fmt.Errorf("boot scenes: %w", err)
	}
	return nil
}

// initBattleAndProducer 建跨服连接池、battle 模块与 Kafka 生产者。
//
// 顺序：跨服池必须在 battle 之前（battle 依赖它透传战斗）。
func (s *Server) initBattleAndProducer() {
	// 跨服连接池（P13）：在模块注册前建好，battle 模块依赖它
	if len(s.cfg.Cross.Nodes) > 0 {
		s.crossPool = gamecross.NewPool(s.cfg.Server.Name, crossHandler{srv: s}, s.logger)
	}
	s.battleMod = battle.New(s.crossPool, centerMatchAdapter{cli: s.centerCli}, gamePusher{srv: s}, s.logger)
	if d, err := config.ParseDuration(s.cfg.Cross.BattleTimeout); err == nil && d > 0 {
		s.battleMod.SetBattleTimeout(d)
	}
	// 排行上报（P14）：战斗结算后写全服竞技场榜
	if s.centerCli != nil {
		s.battleMod.SetRanker(rankReporter{cli: s.centerCli})
	}
	// Kafka 生产者：活动贡献上报（R7.3）等业务共用；消费组在 ⑤ 创建。
	if len(s.cfg.Kafka.Brokers) > 0 {
		s.producer = pkgmq.NewProducer(pkgmq.Config{
			Brokers:      s.cfg.Kafka.Brokers,
			RequiredAcks: s.cfg.Kafka.ProducerRequiredAcks,
		})
	}
}

// initModules 注册全部模块。
//
// Module 对象进程级共享，一套 Registry 服务所有玩家：玩家数据只允许放
// Context.State 或按 player_id 索引的容器，严禁在共享 Module 上加
// currentPlayer 一类「以为只有一个玩家」的字段。
func (s *Server) initModules() {
	// Module 对象进程级共享，一套 Registry 服务所有玩家
	// （docs/游戏服启动流程解析.md 第 6 节）：玩家数据只允许放 Context.State
	// 或按 player_id 索引的容器，严禁在共享 Module 上加 currentPlayer 一类
	// 「以为只有一个玩家」的字段。
	s.modules = module.NewRegistry()
	s.modules.Register(profile.New(s.logger))
	s.modules.Register(attr.New(s.logger))
	s.modules.Register(bag.New(s.logger))
	s.modules.Register(item.New(s.logger))
	s.modules.Register(s.battleMod)
	// 抢位置：房间 Actor 与玩家同节点，不依赖 MySQL 也能玩（在线发奖）；
	// 离线奖励表在 initSeat 里按 database 是否可用决定是否注入。
	s.modules.Register(seatmod.M)

	// 以下模块依赖 MySQL：mail/chat/guild/team 直写库，quest/equip/skill/copy/
	// shop/activity/signin/loginreward/rank/friend/partner 经 Persister 落库。
	// 无库环境（单测/演示）整体跳过，玩家仍可用 profile/attr/bag/item/battle。
	if s.database != nil {
		s.mailMod = mail.New(mail.NewRepo(s.database), s.logger)
		s.chatMod = chat.New(chat.NewRepo(s.database), chatMessenger{srv: s}, s.logger)
		// 聊天频控：默认 1 条/秒（突发 3），配置负数关闭。
		// 与网关包级限流是两道：包限流管总量，这里管「单条成本」。
		if iv := s.cfg.Limit.ChatInterval(); iv > 0 {
			s.chatMod.SetChatLimiter(ratelimit.NewKeyed(1/iv.Seconds(), 3, 10*time.Minute))
		} else {
			s.chatMod.SetChatLimiter(nil)
		}
		s.modules.Register(s.mailMod)
		s.modules.Register(s.chatMod)
		s.modules.Register(quest.M)
		s.modules.Register(equip.M)
		s.modules.Register(skill.M)
		s.modules.Register(guild.New(guild.NewRepo(s.database), s.logger))
		s.modules.Register(team.New(team.NewRepo(s.database), s.logger))
		s.modules.Register(copy.M)
		s.modules.Register(shop.M)
		// 全服活动贡献上报走包级注入（模块本身已是单例，不再有 New）。
		if s.producer != nil {
			activity.SetProducer(s.producer)
		}
		s.modules.Register(activity.M)
		s.modules.Register(signin.M)
		s.modules.Register(loginreward.M.WithLogger(s.logger))
		// 榜单查询代理到中心服；未配置中心服时模块回「暂不可用」而不是空榜。
		s.modules.Register(rankmodule.New(rankQuerier{cli: s.centerCli}, s.logger))
		// 好友：关系直写 MySQL 事务（双人状态不适合放单玩家快照），缓存只用于在线展示。
		s.modules.Register(friend.New(s.database, s.presence, s.logger))
		// 伙伴：状态进快照，激活/升星与金币消耗同一份 CAS 提交。
		s.modules.Register(partner.M)
		// 场景：协议转发到场景 Actor，位置与视野由场景 Actor 独占。
		s.modules.Register(scenemod.New(s.sceneMgr, s.logger))
		// 跨服玩法：积分是玩法数据不是玩家存档，模块自己管表与内存，
		// 不进 Ext 槽位、不走 flusher。这里只建实例，后台任务在
		// startRPCAndClients 里起（要等 centerCli 建好）。
		s.crossPlayMod = crossplay.New(centerAccessor{srv: s},
			crossplay.NewRepo(s.database), s.logger,
			crossplay.WithServerID(s.cfg.Server.ID),
			crossplay.WithNodeID(s.cfg.Server.Name),
		)
		s.modules.Register(s.crossPlayMod)
	}
}

// startFlusher 起 Write-Behind flusher（非缓存模式的落库通道）。
func (s *Server) startFlusher() error {
	// ④ Write-Behind flusher
	flushInterval, _ := config.ParseDuration(s.cfg.Flush.Interval)
	stagger, _ := config.ParseDuration(s.cfg.Flush.Stagger)
	// 墓碑删除（12.4.5）：业务登记 MarkDelete，本周期内合批 DELETE
	var deleteFn flush.DeleteFunc
	if s.database != nil {
		deleteFn = flush.NewSQLDeleter(s.database.DB).DeleteBatch
	}
	s.flusher = flush.New(flush.Config{
		ShardCount: s.cfg.Flush.ShardCount,
		Interval:   flushInterval,
		Stagger:    stagger,
		BatchRows:  s.cfg.Flush.BatchRows,
		DeleteFn:   deleteFn,
	}, s.persistPlayer, s.logger)
	s.flusher.Start(s.runCtx)
	return nil
}

// initPlayerManager 建玩家管理器并注入反向依赖。
func (s *Server) initPlayerManager() {
	// 落库调度：内存权威模式下，所有玩家状态变动都走 flusher——
	// 它的数据源是 Actor 内存（persistPlayer → SaveMsg → savePlayer），
	// Redis 只是尽力同步的副本，不参与落库。
	//
	// 历史上这里是二选一（缓存模式置空、交给 writebehind 消费 Redis 队列）。
	// 改成内存权威后两条路不再互斥：writebehind 仍可保留为「跨进程副本
	// 通道」，但落库的唯一来源是内存。
	s.players = player.NewManager(s.actorSys, s.modules, s.logger, s.repo, s.flusher.MarkDirty, s.sendToClient)
	// 场景心跳与重连同步：反向依赖由组装层注入，player 包不认识 scene。
	s.players.SetSceneLink(s.sceneMgr)
	// 跨节点顶号：别的节点接管本玩家的在线归属时，会发 KickMsg 过来，
	// Actor 收到后回调这里关闭本节点的网关会话（与同节点顶号同一条下线路径）。
	s.players.SetKickHook(s.kickLocalPlayer)
	// 跨节点（P0）：本节点标识 + 在线归属表。Resolve 据此在本地未命中时
	// 返回远程 PID（Send 自动走 NATS 直达）；presence 未配置（无 Redis）
	// 时退化为纯本地查询。
	s.players.SetNodeID(s.cfg.Server.Name)
	if s.presence != nil {
		s.players.SetPresence(s.presence)
	}
	// 登录预加载（12.6）：三表并行拉取 + 5s 超时保护
	if s.database != nil {
		preloadTimeout := player.DefaultPreloadTimeout
		s.players.SetPreloader(player.NewPreloader(s.database, s.logger, preloadTimeout))
	}
}

// initSeat 拉起单服抢位置房间，并把路由器/离线奖励表注入 seat 模块。
//
// 必须在 initPlayerManager 之后：在线发奖要用玩家管理器的本地索引；
// 但要在开始接收连接之前（Boot 里紧跟 initPlayerManager），保证首个玩家
// 登录时模块依赖已就绪。
func (s *Server) initSeat() {
	var store *seat.Store
	if s.database != nil {
		store = seat.NewStore(s.database)
	}
	s.seatMgr = seat.NewManager(s.actorSys, store, s.logger, s.deliverSeatReward)
	seatmod.SetRouter(s.seatMgr)
	s.logger.Info("seat rooms initialized", "rooms", s.seatMgr.Count())
}

// startKafkaConsumers 启动充值/邮件/跨服私聊的消费组。
func (s *Server) startKafkaConsumers(deduper pkgmq.Deduper) error {
	// ⑤ Kafka 消费者（充值/邮件/跨服私聊）
	if len(s.cfg.Kafka.Brokers) > 0 {
		group, err := gamemq.NewGroup(s.cfg, gamemq.Deps{
			Deduper:  deduper,
			DB:       s.database,
			Presence: s.presence,
			Players:  s.players,
			Sys:      s.actorSys,
			Producer: s.producer,
			Mail:     s.mailMod,
			Chat:     s.chatMod,
			Logger:   s.logger,
			NodeID:   s.cfg.Server.Name,
		})
		if err != nil {
			return fmt.Errorf("kafka consumers: %w", err)
		}
		s.consumers = group
		group.Run(s.runCtx)
		s.logger.Info("kafka consumers started", "count", group.Len())
	}
	return nil
}

// registerEtcd 向注册中心登记本节点（服务发现用）。
func (s *Server) registerEtcd() error {
	// ⑥ etcd 注册
	etcdReg, err := gameetcd.New(s.cfg.Etcd.Endpoints)
	if err != nil {
		return fmt.Errorf("etcd: %w", err)
	}
	s.etcdReg = etcdReg

	node := gameetcd.Node{
		ID:      s.cfg.Server.Name,
		Service: "game",
		Addr:    s.cfg.Server.GRPCAddr,
		Version: "1.0.0",
	}
	cancel, err := etcdReg.RegisterWithKeepalive(s.runCtx, node, s.cfg.Etcd.LeaseTTL)
	if err != nil {
		return fmt.Errorf("register: %w", err)
	}
	s.etcdCancel = cancel
	return nil
}

// startRPCAndClients 起 gRPC server，并连中心服与跨服节点。
//
// 返回错误只有一种情况：NATS 相关的配置本身不成立（节点名/分组名拼不出
// 合法 subject）。这类错误必须在启动期暴露——跑到运行期就是"消息发不出去
// 且没人报错"，比启动失败难查得多。
func (s *Server) startRPCAndClients() error {
	// ⑦ gRPC server
	s.gameRPC = rpc.NewGameServer(s, s.logger)
	s.rpcServer = rpcpkg.NewServer(s.cfg.Server.GRPCAddr, s.logger)
	internalv2.RegisterGameServiceServer(s.rpcServer.GRPCServer(), s.gameRPC)

	go func() {
		if err := s.rpcServer.Start(s.runCtx); err != nil && err != context.Canceled {
			s.logger.Error("grpc server error", "err", err)
		}
	}()

	// 建立到中心服的 Report 流（9.2：断流指数退避重连）
	if s.centerCli != nil {
		go s.centerCli.Start(s.runCtx)
		s.logger.Info("center client started", "center", s.cfg.Center.Addr)
	}

	// 建立到跨服节点的 CrossService 流（10.2：断流指数退避重连）
	if s.crossPool != nil {
		s.crossPool.Start(s.runCtx, s.cfg.Cross.Nodes)
		s.logger.Info("cross pool started", "nodes", s.cfg.Cross.Nodes)
	}

	// 跨服玩法 NATS 通道：建连 + 订阅本服下行（分组/改分）。
	// 未配 URL 时 natsBus 为 nil——玩法整体不启用（报名/上报/改分都被
	// crossplay.Center.Ready() 拒绝），不存在 gRPC 降级路径。
	if s.cfg.Nats.URL != "" {
		// 节点名与分组名会被拼进 subject（relay.node.{self}.from.{self} 等）。
		// 带 '.'/'*'/'>' 的名字不是"名字怪"，而是**改变路由语义**：名叫
		// "game.01" 的节点会发到 relay.node.game.01.from.game.01，订阅
		// relay.node.game.* 的调试卷也能收到它，且它的 relay.group 订阅会
		// 落到别人的命名空间里。这里直接拒绝启动。
		if err := natsx.ValidateToken("server.name", s.cfg.Server.Name); err != nil {
			return fmt.Errorf("nats: %w", err)
		}
		if err := natsx.ValidateToken("server.group", s.cfg.Server.Group); err != nil {
			return fmt.Errorf("nats: %w", err)
		}
		rw, _ := config.ParseDuration(s.cfg.Nats.ReconnectWait)
		to, _ := config.ParseDuration(s.cfg.Nats.Timeout)
		natsCfg := natsx.Config{
			URL:           s.cfg.Nats.URL,
			Prefix:        s.cfg.Server.Env,
			User:          s.cfg.Nats.User,
			Password:      s.cfg.Nats.Password,
			Token:         s.cfg.Nats.Token,
			CredsFile:     s.cfg.Nats.CredsFile,
			Secure:        s.cfg.Nats.Secure,
			CAFile:        s.cfg.Nats.CAFile,
			ClientCert:    s.cfg.Nats.ClientCert,
			ClientKey:     s.cfg.Nats.ClientKey,
			SkipVerify:    s.cfg.Nats.SkipVerify,
			ReconnectWait: rw,
			MaxReconnect:  s.cfg.Nats.MaxReconnect,
			Timeout:       to,
			// 服务端异步拒绝（权限不足/慢消费者）只从这里出来：不接这个
			// 回调，越权发布就是"发送方以为成功、接收方永远收不到"。
			ErrorHandler: func(err error) { s.logger.Warn("nats async error", "err", err) },
		}
		// 不配认证也能跑通（本地开发/内网），但必须留一条可搜的警告：
		// 无认证的总线看起来跟正常的一模一样，只有这一行日志能提示
		// "任何能连上 4222 的进程都能冒充本节点发消息"。
		if !natsCfg.HasAuth() {
			s.logger.Warn("nats has no auth: any client that can reach the bus can impersonate any node",
				"url", s.cfg.Nats.URL)
		}
		bus, err := natsx.Connect(natsCfg)
		if err != nil {
			// 没有降级路径：跨服玩法与跨节点 relay 都以这条总线为唯一通道。
			// 进程继续跑（本服玩法不受影响），但这两项能力不可用——显式说明，
			// 避免运维看到 "falls back" 之类的措辞去 gRPC 侧找不存在的兜底。
			s.logger.Error("nats connect failed: crossplay and cross-node relay unavailable", "err", err)
		} else {
			s.natsBus = bus
			s.startCrossplayNATS(bus)
			// 通用 relay 接收侧：中心服已退出转发，业务服之间直接经
			// relay.node.{self}.from.* / relay.group.{group}.from.* 收发。
			s.startRelayNATS(bus)
		}
	}

	// 跨服玩法：加载库 + 起上报/落库节拍。
	// 放在这里而不是 initModules 里，是因为它要读 centerCli 与 serverID，
	// 而那两个在装配顺序上更晚（模块先建好实例，任务后启动）。
	if s.crossPlayMod != nil {
		s.crossPlayMod.Start(s.runCtx)
	}
	return nil
}
