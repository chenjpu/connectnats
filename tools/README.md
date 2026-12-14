# connectnats-vet

`go vet` 的自有检查。库在运行期只能把调用方的错误变成**有界且可观测**（`WithMaxConcurrentCalls` → `ResourceExhausted`、`StreamStarted`/`StreamEnded` 差值、`Shutdown` 的 residue 计数），不能阻止它写错。这个模块补三件静态检查。

## 规则

| 规则 | 报什么 | 不报什么 |
|---|---|---|
| `connectnatsstreamclose` | 在函数内创建、既没有 `Close` 也没有交给别人的 `connect.ClientStream`：它会一直占着并发名额与路由。`:=` 与 `var stream, err = ...` 两种绑定形式都查；创建后用 `stream = nil` 覆盖掉句柄也算漏 | 已 `defer stream.Close()`、被 `return`、被传给别的函数、被赋给另一个变量/字段、或被闭包捕获（所有权可能已经转移） |
| `connectnatsunaryctx` | 一元调用（接收者类型名以 `Client` 结尾、第二个参数是 `*connect.Request` 的方法）与 `Transport.NewClientStream` 收到**没有 deadline** 的 ctx：`context.Background()`/`TODO()`，以及从它们派生的 `WithValue`。`WithoutCancel` 无论包着什么都会丢掉 deadline，因此总是报 | 调用方传入的 ctx；`WithTimeout`/`WithDeadline`；`WithCancel`（调用方拿到了 cancel 句柄）；接收者不是 `...Client` 的同签名函数（服务端 handler、本地 helper） |
| `connectnatshandlerctx` | 传给 `connect.NewUnaryHandler`/`NewServerStreamHandler`/`NewClientStreamHandler`/`NewBidiStreamHandler` 的 handler 字面量从不读 `ctx`，把参数写成 `_`，或干脆不写参数名：取消与 deadline 都无法中止它 | 读过 ctx 的 handler；以命名函数注册的 handler（本规则只跟字面量） |

局部变量按「源码顺序 + 外层块」解析到调用点的定义：调用之后的赋值、兄弟分支里的赋值都不会被读回到这次调用，多值赋值（`ctx, cancel := ...`）与自引用赋值（`ctx = context.WithValue(ctx, ...)`）也按实际值跟踪。

三条规则都**只查非测试文件**。测试里的 `context.Background()` 由 `-timeout` 兜底，测试里漏关的流由运行期断言 [`StreamTracker`](https://pkg.go.dev/github.com/chenjpu/connectnats#StreamTracker) 抓，两者分工不重叠。

## 用法

```sh
go install github.com/chenjpu/connectnats/tools/cmd/connectnats-vet@v1.0.0

go vet ./...                                     # 标准检查，照常跑
go vet -vettool=$(which connectnats-vet) ./...   # 本模块的检查
```

**两条命令都要跑**：`-vettool` 是整体替换而不是扩展，跑第二条时 `printf`/`lostcancel`/`copylocks` 等标准 analyzer 不生效。本模块不枚举标准 analyzer 清单，是因为那份清单每个 Go 版本都会变，跟着维护的收益为零。

CI 里挂两行即可：

```yaml
- run: go vet ./...
- run: go vet -vettool=$(go run github.com/chenjpu/connectnats/tools/cmd/connectnats-vet@v1.0.0) ./...
```

## 抑制

规则是保守的，但仍会有「值被传出后由别人关闭」「测试里就是要一个没有 deadline 的调用」这类情况。在**被报告的那一行**加注释即可：

```go
ctx := context.Background() // connectnats:allow
```

匹配同时要求行号与文件名一致：另一个文件恰好同一行的注释不会误伤。`connectnatshandlerctx` 报在 context 参数那一行，多行 handler 的注释写在参数行上，而不是 `func(` 那一行。

不用 `//nolint`，避免把工具绑死在 golangci-lint 上。

## 为什么是独立模块

检查需要 `golang.org/x/tools`，而库本身不引入它。放在同仓库的嵌套模块 `tools/` 里，主模块的 `go.mod` 与使用者的依赖图都不受影响；`go build ./...`、`go vet ./...`、`golangci-lint run ./...` 在主模块根目录也不会走进这个目录（Go 在模块边界停下），所以 CI 里另有一个 `tools` job 单独跑 build、vet、test、lint，再用工具反过来查库。

## 版本

与库同一条 tag 线：主模块是 `v1.0.0`，本模块是 `tools/v1.0.0`。规则与 API 同版本发布，不存在「用新规则查旧代码」的错配。

## 已知盲区

- handler 以命名函数注册时不检查（只跟字面量）；
- 流被存进结构体字段或跨 goroutine 传递时，规则按「所有权已转移」放过，不追；
- 一元调用的 ctx 来自函数返回值（如 `ctx := newCtx()`）时无法判断，不报；
- 不检查 `Service` 侧 handler 是否真的响应了 ctx 取消（只检查有没有读 ctx）。
