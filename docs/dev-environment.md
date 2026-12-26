# 开发环境与本地门禁

本文件记录本仓库在 Windows 上的可靠开发方式：工具链位置、逐次提交前的检查命令、以及几个会浪费时间的平台坑。目标是让「换一台机器」或「隔一周再来」时不必重新踩一遍。

状态日期：2026-12-16。验证环境：Windows 11 + PowerShell 7，Go 1.27.5（`go.mod` 的 `toolchain` 固定 1.27.5，`go` 指令根与 `example/` 为 1.27.0、`tools/` 为 1.26.0，见 ADR-087；`go env CC` = `gcc`，MinGW-W64 16.2.0），golangci-lint v2.15.0，WSL 3.0.5（kernel 6.18.58.1-1）里的 Ubuntu，Go 1.27.5 linux/amd64，gcc 15.2。

## 1. 工具链与路径

| 工具 | 位置 / 版本 | 用途 |
|---|---|---|
| Go | 1.27.5 windows/amd64；`GOPATH=D:\go-tpl` | 构建、测试 |
| golangci-lint | v2.15.0 | 提交前 lint 门禁 |
| protoc | `D:\protoc3\bin\protoc.exe`（33.5） | 生成示例代码 |
| buf | 1.75.0 | proto 校验 |
| `protoc-gen-go` | `D:\go-tpl\bin` | 生成消息 |
| `protoc-gen-connect-go` | **未安装** | 示例的 connect 桩是手写/既有产物，重新生成前需先安装 |
| nats-server | `D:\go-tpl\bin\nats-server.exe` | 手工探针；测试用进程内 server，不依赖它 |
| gcc | `C:\Users\Administrator\scoop\apps\mingw-winlibs\current\bin\gcc.exe`（MinGW-W64 16.2.0） | Windows 原生 `-race` 的 cgo 链接器（`go env CC` 默认取 PATH 上的 `gcc`） |

## 2. 提交前门禁

四项都要跑，缺一不可：

```powershell
cd E:\Opensource\rpc-labs\connectnats-go

# 1) gofmt：PowerShell 不展开通配符，必须显式循环
Get-ChildItem -Filter *.go | ForEach-Object { gofmt -l $_.FullName }

# 2) vet
go vet ./...

# 3) lint（要求 0 issue）
golangci-lint run ./...

# 4) 全量测试
go test -count=1 -timeout 10m ./...
```

`gofmt -w *.go` 在 PowerShell 下不会展开 `*.go`，只会报文件不存在；写文件同样用上面的 `ForEach-Object` 形式。

上述步骤也可以走统一入口 `task check`（go-task v3，`task --list` 查看全部目标）或等价的 `make check`：它依次运行 `fmt-check`、`docs`（文档一致性）、`budgets`（分配预算）、`vet`（含 386 检查）、`lint`、`test`，对应 CI 的 `build` / `test` / `lint` 步骤；`task race`、`task tools`、`task examples`、`task vuln` 单独运行。这些本地目标只是快捷入口，不替代 CI，也不替代下面列出的泄漏检查；CI 仍是权威门禁。

`golangci-lint` 还带两条复杂度棘轮：`gocyclo.min-complexity: 15` 与 `funlen`（100 行 / 60 语句）。阈值刻意低于 `optimization-plan.md` §3.2 里每一处推迟的拆分，所以**新增**函数超限必须拆开，或在声明上带一行 `//nolint:<linter> // 理由`；现有 6 个函数（`gocyclo`，其中 2 个同时命中 `funlen`：`Mount`、`dispatchUnary`）就是这样标注的。`nolintlint` 的 `require-explanation` 与 `require-specific` 已启用，没写理由、没点名 linter 或已经用不上的 `//nolint` 都会让 lint 失败；`godox` 只盯 `FIXME`（`TODO` 是「计划中的事」，合法），全树为 0。顺带把函数拆小了，要同时删掉对应的 `//nolint`，否则棘轮只会越来越松。

`dupl` 的阈值从默认 150 降到 100：唯一的超线处是两端 `metricsEndInfo` 的纯组装，已抽成 `metrics.go` 的 `endSnapshot.apply`，两端各留 5 行快照。不再往 80/60 压——ADR-039 已论证两端是「同一协议步骤 + 各自状态」，压太低会把合法对偶判成重复。

棘轮只管库本身：`example/` 与 `tools/` 是独立的子模块，但 CI 用同一份配置跑它们，所以配置里按路径单独排除这两类 linter（其它 linter 照旧）。示例的 `run` 是一路 `if err != nil` 的线性脚本，分析器是单遍 AST 遍历，为分数拆开只会更难读。在 `example/` 或 `tools/` 里跑 `golangci-lint run ./...` 也走这份配置，路径前缀分别是 `example/`、`tools/`。

分配预算是单独一条用例：`go test -run '^TestBenchmarkBudgets$' -count=1 .`。它断言四条热路径的 `allocs/op` 与 `B/op` 不超过当前树的记录值（1.0.2 时为 `ParseFrame` 1 / 48 B、`Unary` 78 / 5900 B、`BidiPingPong` 46 / 2790 B；ADR-058 之后 `Unary` 收窄为 77 / 5800 B，ADR-061 之后为 70 / 5500 B，ADR-062 之后 `BidiPingPong` 为 44 / 2650 B，ADR-064 之后 `Unary` 为 66 / 5400 B，ADR-067 之后 `Unary` 为 60 / 5330 B、`BidiPingPong` 42 / 2570 B，ADR-068 之后 `Unary` 为 56 / 5200 B，ADR-069 之后为 `Unary` 52 / 5000 B；ADR-091 之后预算不变，`BenchmarkUnary` 的 `Background()` 走跳过 `AfterFunc` 的路径，带可取消 ctx 的测量为 55 allocs/op / 约 5062 B，见 ADR-091；ADR-094 之后为 `Unary` 50 / 4920 B、`BidiPingPong` 34 / 2170 B，并新增 `UnaryDeadline` 65 / 5976 B，覆盖 ADR-091 的可取消 ctx watcher），`ns/op` 只写日志（跨机器噪声大于要抓的漂移）。它在 `-race` 下自我跳过，因为竞态运行时的分配会计进同一个计数器，所以 CI 的 `test` job 在 `-race` 全量之前单独跑一次。收益型改动把上限调低是这条用例的一部分：不收窄就等于把省下来的分配又还回去。记录值与断言只适用于 linux/amd64：其他平台在本地自跳过，CI 仍在 linux/amd64 上把关。

需要判断「某处加锁或分配是不是热点」时，用同一条基准同时取两份 profile：`go test -run '^$' -bench '^BenchmarkUnaryParallel$' -benchtime 3s -mutexprofile m.out -cpuprofile c.out .`，再 `go tool pprof -top -focus=<符号名> m.out`（或 `c.out`）。`Dropped()` 与 `metricsInfo` 两条挂账就是用这条命令关闭的，数字与边界见台账 §13.7。

判断「分发串行点有没有饱和」用 `go test -run '^$' -bench '^BenchmarkBidiConcurrentStreams$' -benchtime 2s -count 1 .`（加 `-cpuprofile c.out` 取 profile）。它不改预算、不进常规门禁，数字与结论见 ADR-070。

文档也有一条机械检查：`go test -run '^TestDocumentationConsistency$' -count=1 .`，CI 的 `test` job 同样在长步骤之前单独跑。它只查仓库自己能回答的事——ADR 编号唯一、连续、递增，全仓库的 `ADR-NNN` 引用都有对应标题，README 与 `docs/` 的相对链接目标存在，`CHANGELOG` 的版本唯一、严格递减且日期不倒挂。它**不**比对 gate/mutation/claim 数与 `trustlab` 规格：规格在另一个仓库，这个比对属于 `trustlab` 的运行，放进这里只会变成跨仓库的 flake。

`go test` 还会在每个包的 `TestMain` 里跑资源泄漏检查，失败时直接让该包红：

- 根包用 `goleak` 查 goroutine 泄漏；每个流必须恰好释放 reader、keepalive 与订阅。
- `internal/natstest` 记录每个进程内 NATS server，全部测试结束后仍有监听者就失败并打印地址。一个漏关的 server 会一直占着 loopback 端口，反复运行可能耗尽临时端口。
- `internal/testgate` 在全部测试结束后检查堆增长（上限 32 MiB）与（Linux）fd 增长（允许 +16）。堆阈值故意宽松，用于抓「整个进程都不释放」的泄漏；逐调用泄漏由 `soak_test.go` 的增长判据精确覆盖。
- Windows 的 `GetProcessHandleCount` 把 runtime 线程/事件句柄也算进去，计数随测试活动正常增长，无法区分泄漏，因此 Windows 只跑堆与监听检查；fd 检查在 WSL/Linux/CI 生效。
- CI 的 `test` 与 nightly `soak` job 另查残留的 `nats-server` 进程，防止将来某个用例改成启动外部进程后忘记关闭。

## 3. 换行与编码

- 仓库没有 `.gitattributes`，`core.autocrlf=true`：检出为 CRLF，提交时归一化为 LF。`git add` 时看到 `LF will be replaced by CRLF` 的 warning 是正常现象，不需要处理。`.editorconfig` 约定 Go/`go.mod`/`go.sum`/`Makefile` 用 tab、默认 LF 行尾、Markdown 保留尾空白；它只影响遵守 EditorConfig 的编辑器，不改变 git 的换行转换。
- 用 `git checkout` 还原文件会把它变回 CRLF；这不会改变仓库内容，但会让 `gofmt -l` 之外的工具（如 diff 阅读）看着别扭。
- 控制台默认代码页会把中文显示成乱码。读写文档一律用编辑工具（read/write/edit），不要把中文文档内容经控制台往返；需要看控制台中文时先 `chcp 65001`。

## 4. 提交规范

- 只显式 `git add <具体文件>`，**不要** `git add -A` 或 `git add .`。历史上一次 `git add -A` 把三份未跟踪的 RFC 输入文档带进了提交。
- 提交前看 `git diff --cached --stat`，确认文件清单与行数；单个提交 ≤600 行（生成代码单独说明）。
- 标题自描述：`fix:`/`docs:`/`feat:` 前缀 + 一句说明（例如 `fix: keep deferred pings and idle progress honest`）；内部任务 ID 只在正文需要时出现，不能作为标题的唯一信息。
- **PowerShell 双引号会展开 `$SRV`、`$?` 等变量**，提交信息里含 `$` 时一律用单引号：`git commit -S -m 'V2-P13-C: report $SRV.STATS ...'`。
- 全部提交使用 GPG 签名，密钥 `3307FBCB216AE5B3590DA64277C7D345C0554C60`（`chenjpu <chenjpu@gmail.com>`）。用 `git log --show-signature -1` 核对。
- 失败过的 amend 要重新跑 `git show --stat` 确认签名与文件清单。

## 5. 竞态检测（`-race`）

`-race` 需要 cgo。本机两条路径都可用，**验收以 Linux 为准**，Windows 原生跑法只作快速预检。

Windows 原生（2026-12-08 起可用）：

```powershell
cd E:\Opensource\rpc-labs\connectnats-go
$env:CGO_ENABLED = "1"
go test -race -count=1 -timeout 20m ./...
```

前提是 cgo 工具链能链接 Go 的竞态运行时。`go env CC` 现在是 `gcc`（MinGW-W64 16.2.0）。此前本机用的是 zig 0.17.1，它的 sysroot 不带 Windows SDK 的 `synchronization.lib`——竞态运行时要用 `WaitOnAddress`/`WakeByAddress*`，于是链接期报 `unable to find dynamic library "synchronization"`，测试二进制根本生成不出来。换成 gcc 后该错误消失：2026-12-08 用一个故意写数据竞争的最小程序复验，竞态检测器正常报出 `WARNING: DATA RACE`；随后全量 `go test -race -count=1 ./...` 也在 Windows 上跑通（不含 fd 门禁，见下）。

WSL2（与 CI 同判据）：

```powershell
wsl.exe -d Ubuntu -- bash -lc 'cd /mnt/e/Opensource/rpc-labs/connectnats-go && export CGO_ENABLED=1 GOMODCACHE=/mnt/d/go-tpl/pkg/mod && go test -race -count=1 -timeout 20m ./...'
```

`example/` 与 `tools/` 是独立模块，`./...` 不会走进它们（Go 在模块边界停下），要各跑一遍：

```powershell
wsl.exe -d Ubuntu -- bash -lc 'cd /mnt/e/Opensource/rpc-labs/connectnats-go/example && export CGO_ENABLED=1 GOMODCACHE=/mnt/d/go-tpl/pkg/mod && go test -race -count=1 ./...'
wsl.exe -d Ubuntu -- bash -lc 'cd /mnt/e/Opensource/rpc-labs/connectnats-go/tools && export GOMODCACHE=/mnt/d/go-tpl/pkg/mod && go test -count=1 ./...'
```

为什么验收仍走 WSL/Linux：

- `internal/testgate` 的 fd 泄漏检查读 `/proc/self/fd`（`descriptors_linux.go` 带 `//go:build linux`），Windows 只有堆与监听检查（§2）。同一条命令在 Windows 上绿，覆盖范围比 Linux 少一项。
- CI 的 `test` job 跑在 `ubuntu-latest`；本地再造一条 Windows/gcc 竞态路径，等于多一个「本地绿、CI 红」的分叉点。
- `trustlab` 两份规格的 `runner.kind` 都是 `wsl`，证据链只认这条路径。

前提与说明：

- WSL 里需要 gcc（本机 Ubuntu 的 gcc 15.2 可用）与 `CGO_ENABLED=1`。
- `GOMODCACHE` 指向 Windows 侧模块缓存（`/mnt/d/go-tpl/pkg/mod`）可以省掉重复下载；三个 `go.mod` 的最低版本为根与 `example/` 的 `go 1.27.0`（`nats-server/v2 v2.15.4` 等依赖要求）与 `tools/` 的 `go 1.26.0`（n-1），`toolchain go1.27.5` 让 WSL 自动选用或下载 linux/amd64 的 1.27.5 工具链到同一缓存。不要把补丁号写进 `go` 指令：它会是下游的硬下限；1.27.0–1.27.4 带 GO-2026-7037/7038/7039/7049/7051/7052（`net/http`、`encoding/json`、`mime/multipart`），开发、CI 与证据必须保持 1.27.5，`govulncheck` 才能通过（ADR-087）。
- 测试用进程内 nats-server，不依赖 Windows 的 `nats-server.exe`，WSL 下无需额外二进制。
- 首次带 `-race` 编译较慢；之后的增量编译走 WSL 内的构建缓存。
- WSL 偶尔起不来，报 `Wsl/Service/CreateInstance/ERROR_TIMEOUT`；`wsl.exe --shutdown` 后重试通常恢复。

### 5.1 取消落在 `opening` 宽限期

`-race` 首次全量跑暴露出 `TestCommittedButCanceled` 的不稳定：客户端在 `ready` 到达之前取消时，协议 §10.5 要求客户端保留出路 `min(keepaliveInterval, 5s)`（默认正好 5s），`cancel` 帧要等宽限期结束才发出；而该用例的观察窗口也是 5s，于是偶发超时。

这是协议规定的行为，不是传输层 bug。修法是让用例先等客户端的 `StreamReady` 回调（证明 `ready` 已处理），再取消，这样 `cancel` 立即发出。新增用例若要覆盖「取消早于 `ready`」，必须把观察窗口设得比宽限期长，并在注释里写明。

验证（2026-12-02）：修复后在 WSL2 Ubuntu 上连续跑 3 次 `go test -race -count=1 -timeout 20m ./...`，全部通过（主包 2.954s / 2.674s / 2.628s），无 data race 报告。

### 5.2 WAN 与客户端断链

`wan_test.go` 的两条用例默认 `t.Skip`，因为它们经环回代理注入至少 40ms 的 RTT 并主动切断客户端链路，比默认套件慢、也更依赖时序。夜间由 `nightly` 的 `wan` job 以 `-race` 运行；改到传输层终止路径或代理本身时，本地手动跑：

```powershell
wsl.exe -d Ubuntu -- bash -lc 'cd /mnt/e/Opensource/rpc-labs/connectnats-go && export CONNECTNATS_WAN=1 CGO_ENABLED=1 GOMODCACHE=/mnt/d/go-tpl/pkg/mod && go test -race -count=1 -run "^(TestWANLatencyKeepsCallsCorrect|TestPartitionEndsInflightCallAndRecovers)$" .'
```

走 leaf 链路的 `TestLeafNodeCrossesInterestAndStreams` 不受门控，随 `./...` 一起跑；代理自身的延迟、Cut/Restore 与 Close 由 `internal/natstest/proxy_test.go` 在默认套件里直接覆盖，不需要开这个门。


## 6. 本机 NATS 与手工探针

```powershell
D:\go-tpl\bin\nats-server.exe -m 8222 -js -sd C:\tmp\js
```

- 监听 `127.0.0.1:4222`，监控 `:8222`。
- 临时探针目录（例如 `internal/microprobe`）用完即删，不要提交；`git status` 出现陌生目录时先确认来源。
- 自动化测试不依赖这个进程：`internal/natstest` 在进程内启动 server 并让 OS 分配端口。

## 7. 已知坑清单

| 现象 | 原因 | 处理 |
|---|---|---|
| `gofmt -w *.go` 报文件不存在 | PowerShell 不展开通配 | 用 `Get-ChildItem -Filter *.go` 循环 |
| `git add` 大量 CRLF 警告 | `core.autocrlf=true` 且无 `.gitattributes` | 忽略；git 会归一化为 LF |
| 提交信息里的 `$SRV` 变成空/异常 | PowerShell 双引号展开变量 | 用单引号 `-m '...'` |
| 控制台中文乱码 | 代码页非 UTF-8 | `chcp 65001`；文档读写用编辑工具 |
| `go test -race` 链接失败（`unable to find dynamic library "synchronization"`） | cgo 工具链是 zig，sysroot 缺 Windows SDK 的 `synchronization.lib` | 让 `go env CC` 指向 gcc（MinGW-W64）；本机 2026-12-08 起已如此，见 §5。仍不行就回 WSL |
| 全量测试偶发 `TestCommittedButCanceled` 失败 | 高并发下 handler 未及时观察取消，重跑通过 | 单独重跑确认；持续出现再查 |
| 全量测试报 `address already in use` / 临时端口不足 | 端口被占：本套件内的泄漏会被 `TestMain` 直接报出；其余来自机器上其他进程 | 先看失败包是否给出 `natstest: ... still running`；没有就用 `Get-NetTCPConnection -State Listen` 按 `OwningProcess` 聚合后清理外部进程 |
| `git checkout` 后 diff 显示整文件变化 | 检出为 CRLF | 是换行差异，不是内容变化 |

## 8. 备份

仓库已推送到 `origin`（`github.com/chenjpu/connectnats`），完整历史同时保留在本地。两个故障域足以覆盖整机故障，因此不做周期性异地备份（`docs/decisions.md`「备份裁决」）。

如确有归档或迁移需要，可手动生成一次 bundle：

```powershell
git bundle create E:\backup\connectnats-go-$(Get-Date -Format yyyyMMdd).bundle --all
git bundle verify E:\backup\connectnats-go-<date>.bundle
```

bundle 是完整历史（含分支与 tag）的单文件快照，可在任意机器用 `git clone <file>.bundle` 还原。它不替代 `origin`，也不设刷新周期。
