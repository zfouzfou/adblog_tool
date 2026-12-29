# adblog

一个面向 OpenWrt 设备的 7×24H ADB 日志抓取工具：零第三方依赖（纯 Go 标准库，前端单文件内嵌），带内置 Web 控制台，支持多设备 / 多流并发、USB 热插拔自动发现、按流精准热更新、轮转与清理、掉线自愈和宿主机时间戳。

An always-on ADB log collector for OpenWrt devices: zero third-party dependencies (pure Go standard library with a single embedded HTML page), a built-in web console, multi-device / multi-stream capture, USB hot-plug discovery, per-stream hot reload, rotation/cleanup, self-healing reconnects and host timestamps.

**中文 | [English](#english)**

---

## 中文

### 特性

- **直连 ADB Server 协议**（TCP `127.0.0.1:5037`，4 位十六进制长度前缀 + payload），不通过 `adb shell` 反复起子进程。
- **默认 `exec:` 协议**：无 PTY 转换、无 `\r\n` 污染；每次读到数据前设置读超时，掉线/半开连接会主动断开重连（默认 60s，按流可覆盖，`0` 关闭）。
- **多设备 + 单设备多流**：每条 `<device, stream>` 拥有独立的 TCP 连接、独立的 goroutine、独立的退避状态、独立的 `RotatingWriter` 和独立文件；任意一条流报错/超时/无权限，不影响同机其它流。
- **Hot-plug 自动发现**：`host:track-devices` 长连接实时感知设备上下线（只对 `device` 状态拉起，`offline/unauthorized/recovery` 忽略），拔出即取消该设备所有流并 Flush+Sync+Close，重复推送不会重复起流。
- **零参数启动**：没有命令行参数时自动加载/生成 `./adblog.json`（不存在的字段按默认值补齐）并启动 Web 控制台 `http://127.0.0.1:8088`。
- **Web 全配置 + 精准热更新**：改流名/命令/超时只重启受影响的那条流；改轮转、保留文件数、标记、宿主机时间戳、轮询等全局项立即生效不断流；改 `out_dir` 前缀会让所有流切到新目录（自动重启一次）。
- **落盘与磁盘保护**：按 `<out_dir>_<时间戳>/<serial>/<stream>/<stream>_<时间戳>_<序号>.log` 分目录分文件；`rotate_mb` 到量自动切新文件；`max_files` 超量按时间删最老（0 = 不限制，默认）。
- **宿主机时间戳（默认开）**：每行开头插入 `[2026-12-29 11:09:25.492] `，按 `\n` 状态机处理跨 TCP chunk 的断行，绝不在一行中间误插。
- **连接/掉线/换文件标记（默认开）**：`===== [adblog] <时间> CONNECTED / DISCONNECTED / RECONNECTED / NEW FILE / FINISHED =====` 写入对应日志文件（写前若上一行未以 `\n` 结尾会先补 `\n`）。
- **一次性命令只跑一次**：`dmesg`、`df -Th && mount` 这类非阻塞命令执行完退出后，该流标记为"已抓完"并停止，不会重复执行（只有改配置/保存/设备重插才会重新跑）。
- **周期快照流（`interval`）**：`interval` 以**秒**为单位（JSON 数字，默认 `0` = 不重复）；填 `10` 后非阻塞命令每 10 秒重新执行一次（每轮输出前写一行 `===== [adblog] ... RUN (stream=..., cmd="...") =====` 标记），流状态保持"抓取中"、不会变 done；`0` 则维持原语义。
- **优雅退出**：`Ctrl+C` / `SIGTERM` / `SIGHUP` / **直接关闭 Windows 控制台窗口** → 取消所有流 → 最后一次 Flush+Sync+Close → 清理设备侧命令后退出（最多等 `exit_timeout` 默认 20s；关窗口时 Windows 只给约 5s，处理器最多等 4s）。每 `sync`（默认 20s）自动 Flush+fsync。
- **设备侧不留孤儿进程**：每条流在设备上以 `echo $$ >/tmp/adblog_<流名>.pid 2>/dev/null; exec sh -c '<cmd>'` 启动（`$$` 经 `exec` 后就是真正跑命令的进程 PID），断开/超时重连/删除流/优雅退出时都会发一条 `kill $(cat pid)` 的清理命令；被强杀（任务管理器结束任务、断电）后，下一次该流启动时也会先按 pid 文件清掉上一轮残留。
- **adb server 自愈**：可选 `auto_restart`：连续 `restart_threshold` 次连不上 adb server 时执行一次 `adb start-server`，带冷却防抖（并发流不会风暴拉起）。

### 下载预编译版本

每个 tag 会构建三个预编译单文件（看 [Releases](https://github.com/zfouzfou/adblog_tool/releases)）：

| 文件 | 平台 | 说明 |
|---|---|---|
| `adblog-windows-amd64.exe` | Windows x64 | 双击/命令行运行 |
| `adblog-linux-amd64` | Linux x86_64 | 静态链接（CGO 关闭） |
| `adblog-linux-arm64` | Linux aarch64 | 静态链接，适合 ARM64 设备/主机 |
| `SHA256SUMS` | 校验和 | `sha256sum -c SHA256SUMS` |

`adblog -h` 第一行会显示版本号（例如 `adblog v1.0 - ...`）。

## 快速开始

需要 Go 1.21+。

```bash
# 本机运行（Linux/macOS）
go build -o adblog .
./adblog

# Windows
go build -o adblog.exe .
adblog.exe

# 交叉编译
GOOS=linux   GOARCH=amd64 go build -ldflags="-s -w" -o adblog-linux-amd64 .
GOOS=linux   GOARCH=arm64 go build -ldflags="-s -w" -o adblog-linux-arm64 .
GOOS=windows GOARCH=amd64 go build -ldflags="-s -w" -o adblog.exe .
GOOS=windows GOARCH=arm64 go build -ldflags="-s -w" -o adblog-arm64.exe .
GOOS=darwin  GOARCH=amd64 go build -ldflags="-s -w" -o adblog-darwin-amd64 .
GOOS=darwin  GOARCH=arm64 go build -ldflags="-s -w" -o adblog-darwin-arm64 .
```

直接运行 `./adblog`（零参数）即会：生成 `./adblog.json`（若不存在）→ 自动发现设备 → 启动 6 条默认流 → 打开 Web 控制台 `http://127.0.0.1:8088`。

### 默认的 6 条流（首次生成配置 / 页面"恢复默认流"）

| 名称 | 命令 | timeout | 类型 |
|---|---|---|---|
| `logread` | `logread -f` | `60s` | 持续跟随（60s 无输出判定假死重连） |
| `kmsg` | `cat /proc/kmsg` | `0` | 持续跟随（不判空闲超时） |
| `dmesg` | `dmesg` | `0` | 一次性快照 |
| `meminfo` | `cat /proc/meminfo` | `0` | 一次性快照 |
| `df` | `df -Th && mount` | `0` | 一次性快照 |
| `vendor_info` | `cat /etc/vendor_info` | `0` | 一次性快照 |

一次性快照执行完即 `state=done`、不再重复执行；若目标机型没有某个文件（如 `/etc/vendor_info`），快照里会记录命令的报错文本，不影响其它流。

### 命令行参数

只有 3 个参数，其余全部通过 Web 页面或 `adblog.json` 配置：

| 参数 | 默认 | 说明 |
|---|---|---|
| `-config <path>` | `./adblog.json` | 配置文件路径；不存在则按默认值生成 |
| `-http <addr>` | 配置文件里的 `http`（默认 `127.0.0.1:8088`） | 本次监听的 Web 地址；`-http ""` 关闭 Web 只抓日志 |
| `-host-ts` | 取配置文件里的 `host_ts` | 本次强制打开宿主机时间戳（`-host-ts=false` 强制关闭） |
| `-h` |  | 打印帮助（含 API、路径说明与示例） |

> 注意：`-http` / `-host-ts` 属于本次运行覆盖；但运行期间在网页上再点一次"保存并热更新"时，页面提交的是当前内存配置，会把这两个覆盖值一并写回 `adblog.json`。

### 配置文件 `adblog.json`

```json
{
  "server": "127.0.0.1:5037",
  "out_dir": "log",
  "buf_size": 65536,
  "rotate_mb": 20,
  "max_files": 0,
  "timeout": "60s",
  "sync": "20s",
  "stats": "60s",
  "progress": "10s",
  "use_exec": true,
  "auto_restart": false,
  "watch": true,
  "host_ts": true,
  "event_markers": true,
  "adb_path": "adb",
  "restart_threshold": 3,
  "restart_cooldown": "30s",
  "backoff_min": "1s",
  "backoff_max": "10s",
  "dial_timeout": "5s",
  "exit_timeout": "20s",
  "http": "127.0.0.1:8088",
  "serials": [],
  "aliases": {},
  "streams": [
    {"name": "logread", "cmd": "logread -f", "timeout": "60s", "rotate_mb": 0, "max_files": 0},
    {"name": "kmsg", "cmd": "cat /proc/kmsg", "timeout": "0", "rotate_mb": 0, "max_files": 0}
  ]
}
```

| 字段 | 默认 | 说明 |
|---|---|---|
| `server` | `127.0.0.1:5037` | ADB server 地址 |
| `out_dir` | `log` | 输出目录**前缀**；实际目录 = `<前缀>_<启动时的本地时间戳>`，时间戳不写进配置。改前缀 → 所有流切到新目录 |
| `buf_size` | `65536` | 每条流独立的固定缓冲区（读缓冲）大小 |
| `rotate_mb` | `20` | 单个文件达到多少 MB 切新文件 |
| `max_files` | `0` | 每条流最多保留几个文件；`0` = 不限制，正数则超出删除最老 |
| `timeout` | `60s` | 各流默认空闲超时（多久无数据判假死重连）；`0` = 关闭 |
| `sync` | `20s` | 定时 Flush+fsync 间隔（掉电最多丢这么久） |
| `stats` | `60s` | 终端汇总统计间隔（0 关闭） |
| `progress` | `10s` | 终端进度行间隔（每条流一行 `total` + `rate`，0 关闭） |
| `use_exec` | `true` | 用 `exec:` 协议；`false` 回退到旧 `shell:`（PTY，会有 `\r\n`，自动剥掉 CR） |
| `auto_restart` | `false` | 连不上 adb server 时是否自动执行 `adb start-server`（热更新即时生效） |
| `watch` | `true` | 用 `host:track-devices` 自动发现设备；`false` 则只按 `serials` 白名单 |
| `host_ts` | `true` | 每行前插宿主机时间戳 `[YYYY-MM-DD HH:MM:SS.mmm] ` |
| `event_markers` | `true` | 在日志文件里写连接/掉线/重连/换文件/结束标记 |
| `adb_path` | `adb` | 自动重启用的 adb 可执行文件（仅 `auto_restart` 时用到） |
| `restart_threshold` | `3` | 连续连接失败多少次触发自动重启 |
| `restart_cooldown` | `30s` | 两次自动重启最小间隔（防抖） |
| `backoff_min` / `backoff_max` | `1s` / `10s` | 断线重连指数退避的起点与上限（握手成功后重置） |
| `dial_timeout` | `5s` | 连接 adb server 的 TCP 超时 |
| `exit_timeout` | `20s` | 收到退出信号后等待各流收尾的最长时间 |
| `http` | `127.0.0.1:8088` | Web 监听地址；`""`/`off` 关闭（改动需重启生效） |
| `serials` | `[]` | 白名单；空 = 抓取所有在线设备 |
| `aliases` | `{}` | 设备别名（仅页面显示用） |
| `streams` | 6 条预设 | 日志流列表，见下表 |

每条流的字段：

| 字段 | 说明 |
|---|---|
| `name` | 流名称（也是子目录名，自动做非法字符替换；重名自动加 `_2`、`_3`） |
| `cmd` | 在设备上执行的命令 |
| `timeout` | 该流空闲超时；留空=继承全局；`0`=不做空闲判定 |
| `interval` | 重复执行间隔，**单位秒**（JSON 数字，默认 `0`）；`0`=不重复（持续跟随，或执行完即"已抓完"）；`10`=每 10 秒重新执行一次（周期快照） |
| `rotate_mb` | 该流单文件上限（MB）；`0`=继承全局 |
| `max_files` | 该流保留文件数；`0`=继承全局 |

`out_dir` 兼容旧配置：读到以 `_YYYYMMDD_HHMMSS` 结尾的值会自动剥掉后缀迁移为前缀。

### Web 控制台

默认 `http://127.0.0.1:8088`，页面文案全部中英双语，每 3 秒刷新一次（只在数据变化时重绘表格，输入框不会被轮询重建）。

- **实时监控**：按流显示 `抓取中 / 重连中 / 已抓完`、实时速率（KB/s，2s 采样）、累计大小、重连次数、最后一次报错、当前文件完整路径。服务端不可达时顶部出现黄色断连提示条。
- **运维操作**：`立即保存所有LOG`（对全部活跃流 Flush+fsync）、`恢复默认流`（重置为 6 条预设并保存生效）。
- **配置表单**：全局项、设备别名/白名单、流的增删改；`保存并热更新`（校验 → 原子写 `adblog.json` → 热应用）、`撤销未保存的修改`、`填入内置默认值`（把当前版本内置默认填进表单，保留别名/白名单）。每个字段下方有一句话说明，并标明"内置默认"与"当前生效值"的区别。

#### HTTP API

| 方法与路径 | 说明 |
|---|---|
| `GET /` | 内嵌的 Web 控制台页面 |
| `GET /api/status` | JSON：`time/uptime_sec/goroutines/server/out_dir/host_ts/event_markers/devices[]/problems[]`；每个设备含 `serial/alias/state/managed/streams[]`，每条流含 `name/cmd/timeout/interval/state/rate_kbs/total_bytes/reconnects/last_error/file/path`；`problems[]` 是未就绪项的诊断提示（`code/level/text`，如 `adb_server_unreachable`、`adb_binary_missing`、`no_devices`、`device_not_ready`、`whitelist_excludes_device`） |
| `GET /api/config` | 当前配置（即磁盘上的 `adblog.json`） |
| `PUT /api/config` | 校验 → 原子保存（临时文件 + rename）→ 热应用；返回 `{"ok":true,"config":{...}}`，校验失败返回 400 及原因 |
| `GET /api/defaults` | 当前版本的内置默认配置（供页面"填入内置默认值"使用） |
| `POST /api/sync` | 立即对全部活跃流 Flush+fsync，返回 `{"ok":true,"synced":N}` |
| `POST /api/preset` | 把 `streams` 重置为 6 条默认预设并保存生效 |

示例：

```bash
curl -s http://127.0.0.1:8088/api/status | head -c 400
curl -s http://127.0.0.1:8088/api/config -o cfg.json
# 修改后用 PUT 热更新（必须是完整配置）
curl -s -X PUT -H 'Content-Type: application/json' --data-binary @cfg.json \
     http://127.0.0.1:8088/api/config
curl -s -X POST http://127.0.0.1:8088/api/sync
curl -s -X POST http://127.0.0.1:8088/api/preset
```

### 输出目录与内容

```
<out_dir>_<YYYYMMDD_HHMMSS>/<serial>/<stream>/<stream>_<YYYYMMDD_HHMMSS>_<seq>.log
```

- 目录名里的时间戳是启动（或改前缀）时生成的本地时间；每次重启会生成新的 `<前缀>_<时间戳>` 目录，旧目录保留。
- 文件名里的时间戳是切换新文件（轮转）的时刻，`<seq>` 是进程内递增序号，保证不重名。
- `serial`、`stream` 会做非法字符替换（`:` `.` `/` `\` 空格等 → `_`）。

启用标记时，文件内容形如：

```
===== [adblog] 2026-12-29 11:09:23.472 NEW FILE (stream=kmsg, file=kmsg_20261229_110923_000004.log) =====
===== [adblog] 2026-12-29 11:09:23.484 CONNECTED (stream=kmsg, cmd="cat /proc/kmsg") =====
[2026-12-29 11:09:25.492] <6>[62252.214319][T1000111] [wdk-c] cpu=0 ...
===== [adblog] 2026-12-29 11:09:23.493 FINISHED (stream=vendor_info, cmd="cat /etc/vendor_info") =====
```

### 热更新语义

| 改动 | 行为 |
|---|---|
| 流的 `cmd` / `name` / `timeout`（含继承的全局 `timeout`）、`interval`、`use_exec`、`out_dir` 前缀 | 只重启**受影响**的流（旧连接关闭、新文件），其它流不断开 |
| `rotate_mb`、`max_files`、`host_ts`、`event_markers` | 立即作用于运行中的 writer，**不断连接** |
| `sync`、`stats`、`progress`、`backoff_*`、`dial_timeout`、`auto_restart` 等 | 立即生效（新值在下一次判定/下一次连接/下一次定时使用） |
| `aliases` | 立即在页面生效 |
| `serials` 白名单 | 立即按照当前设备列表启停相应设备 |
| 保存配置本身 | 会把已 `done` 的一次性流重新执行一次（相当于"重跑一遍快照"） |

### 构建与测试

```bash
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...     # 含假 ADB server 的集成测试
```

测试不依赖真机，内置一个进程内 fake ADB server（支持 track-devices 推送、失败注入、一次性命令、流输出等）。

### 缺失依赖 / 未就绪时的提示

启动依赖只有两样：**一个在跑的 adb server** 与**设备上的 adbd**。缺任何一样时，终端只打一次“hint: ...”说明缺什么、该怎么修，Web 页面顶部同时出现醒目提示条（`/api/status` 的 `problems[]` 也会给出同样的信息），恢复后自动消失：

| 情况 | 提示 code | 页面/终端告诉你做什么 |
|---|---|---|
| adb server 连不上（未运行或地址不对） | `adb_server_unreachable` | 执行 `adb start-server`（或启动你设备工具自带的 adb server）；或在配置里改 `server`；或打开 `auto_restart` 并填好 `adb_path` |
| `auto_restart` 打开但找不到 adb 命令 | `adb_binary_missing` | 安装 Android platform-tools（让 `adb` 在 PATH 中），或把 `adb_path` 改成 adb 可执行文件的完整路径 |
| adb server 在线但没有任何设备 | `no_devices` | 检查设备 USB 连接、设备上的 `adbd` 是否在跑；`adb devices` 应显示为 `device` |
| 设备处于 `unauthorized` / `offline` / `recovery` | `device_not_ready` | 按状态修复（确认设备侧 ADB 授权 / 重新插拔 / 重启 adbd）；变成 `device` 后自动开始抓取 |
| 设备在线但被白名单排除 | `whitelist_excludes_device` | 在页面勾选该设备，或把 `serials` 清空（= 抓取所有在线设备） |

终端示例：

```
2026-12-29 13:30:01.100 hint: adb server unreachable at 127.0.0.1:5037 (dial tcp 127.0.0.1:5037: connectex: No connection could be made ...) -- start it with 'adb start-server' (or the adb server your device tools use), check the 'server' setting, or enable auto_restart with a valid adb_path
2026-12-29 13:31:10.200 hint: adb server 127.0.0.1:5037 reports no devices -- connect the device over USB and make sure adbd is running on it ('adb devices' should list it as 'device')
2026-12-29 13:31:20.300 hint: device 0123456789ABCDEF is unauthorized -- confirm the ADB authorization on the device side (or restart adbd / replug); it is captured automatically once its state becomes 'device'
2026-12-29 13:32:00.400 hint: adb server reachable again at 127.0.0.1:5037
```

### 常见问题

- **关闭窗口 vs Ctrl+C**：现在两者都走优雅退出（Windows 的 `CTRL_CLOSE_EVENT` 被接管，等价于 Ctrl+C：Flush+Sync+Close 并清理设备侧命令；Windows 约 5 秒后强杀，所以处理器最多等 4 秒，`Ctrl+C` 更稳）。只有**被强杀/断电**（任务管理器“结束任务”、`taskkill /F`、拔电源）才来不及收尾，此时设备上可能残留 `logread -f`，但下一次该流启动会按 `/tmp/adblog_<流名>.pid` 清掉旧进程。
- **改了配置后旧流还在旧目录？** 改 `out_dir` 前缀会重启所有流；改其它项不会动目录。
- **为什么 df/dmesg 只抓一次？** 它们是非阻塞命令，按语义只执行一次并标记"已抓完"。想重跑：再保存一次配置，或改一下该流的 `cmd`。
- **想让 df/dmesg 定期抓怎么办？** 在流的 `interval` 里填秒数（如 `10`）即可：每 10 秒执行一次并追加到同一个日志文件，每轮输出前会有 `RUN` 标记；流保持"抓取中"。
- **设备没抓到 / 没有 online 事件？** 确认 adb server 地址、设备状态是 `device`（`offline/unauthorized` 不会拉起），以及 `watch` 是否开启 / `serials` 白名单是否包含该设备。
- **Windows 上被占用无法覆盖 exe**：先退出正在运行的实例再替换。
- **升级前遗留的孤儿进程**：旧版本启动的 `logread -f` 不在 pid 文件管理范围内，升级后请手动清一次（如 `kill $(pidof logread)` 或按 `ps` 逐个 kill）；之后由本工具自动管理。

---

## English

### Features

- **Speaks the ADB server protocol directly** (TCP `127.0.0.1:5037`, 4-hex length prefix + payload). No `adb shell` subprocesses.
- **`exec:` by default**: no PTY translation, no `\r\n` pollution. Read deadline per read (`-timeout`, 60s default, per-stream override, `0` disables) so half-open connections are detected and reconnected.
- **Multi-device and multi-stream**: every `<device, stream>` pair owns its own TCP connection, goroutine, backoff state, `RotatingWriter` and log file. A failing/timeout/permission-denied stream never affects the other streams of the same device.
- **Hot-plug discovery** via the `host:track-devices` long connection (only `device` state starts streams; `offline/unauthorized/recovery` are ignored). Unplug cancels all streams of that device with a final Flush+Sync+Close; duplicate pushes never start a second set of streams.
- **Zero-argument start**: with no CLI flags it loads (or creates) `./adblog.json` and starts the web console on `http://127.0.0.1:8088`.
- **Everything configurable from the web UI, with precise hot reload**: stream add/remove or `cmd`/`timeout` changes restart only the affected stream; `rotate_mb`, `max_files`, `host_ts`, `event_markers`, timers apply live without dropping connections; changing the `out_dir` prefix moves all streams to a new directory.
- **Layout and disk guard**: `<out_dir>_<timestamp>/<serial>/<stream>/<stream>_<timestamp>_<seq>.log`; `rotate_mb` starts a new file, `max_files` deletes the oldest files per stream (`0` = unlimited, the default).
- **Host timestamps (on by default)**: `[2026-12-29 11:09:25.492] ` is prepended at each line start using a `\n` state machine, so timestamps are never inserted in the middle of a line split across TCP chunks.
- **Event markers (on by default)**: `===== [adblog] <time> CONNECTED / DISCONNECTED / RECONNECTED / NEW FILE / FINISHED =====` written into the log file (a `\n` is added first if the previous line was incomplete).
- **One-shot commands run once**: non-blocking commands (`dmesg`, `df -Th && mount`, ...) finish and the stream is marked `done` instead of being executed again and again. Re-run happens only on config save or device replug.
- **Periodic snapshot streams (`interval`)**: `interval` is in **seconds** (a JSON number, default `0` = no repeat). With `10` a non-blocking command is executed again every 10s (each run is prefixed with a `===== [adblog] ... RUN (stream=..., cmd="...") =====` marker) and the stream stays `up`, never `done`. `0` keeps the original behaviour.
- **Graceful shutdown**: `Ctrl+C` / `SIGTERM` / `SIGHUP` / **closing the Windows console window** cancels every stream, does a final Flush+Sync+Close, cleans up the device side commands and exits (bounded by `exit_timeout`, 20s default; on window close Windows only allows ~5s, the handler waits up to 4s). Periodic Flush+fsync every `sync` (20s default).
- **No orphan processes on the device**: every stream is started as `echo $$ >/tmp/adblog_<stream>.pid 2>/dev/null; exec sh -c '<cmd>'` (`$$` becomes the PID of the command after `exec`); on disconnect, idle-timeout reconnect, stream removal and graceful exit a `kill $(cat pid)` cleanup command is sent. After a hard kill (Task Manager end task, power loss) the next start of that stream kills the previous PID from the pid file first.
- **adb server self-healing**: optional `auto_restart` runs `adb start-server` once after `restart_threshold` consecutive failures, with a cooldown so concurrent streams cannot storm it.

### Prebuilt binaries

Every tag builds three single-file binaries (see [Releases](https://github.com/zfouzfou/adblog_tool/releases)):

| file | platform | notes |
|---|---|---|
| `adblog-windows-amd64.exe` | Windows x64 | run from a terminal or double-click |
| `adblog-linux-amd64` | Linux x86_64 | statically linked (CGO off) |
| `adblog-linux-arm64` | Linux aarch64 | statically linked, for ARM64 hosts/devices |
| `SHA256SUMS` | checksums | `sha256sum -c SHA256SUMS` |

`adblog -h` prints the version on its first line (e.g. `adblog v1.0 - ...`).

## Quick start

Requires Go 1.21+.

```bash
# local run (Linux/macOS)
go build -o adblog .
./adblog

# Windows
go build -o adblog.exe .
adblog.exe

# cross compile
GOOS=linux   GOARCH=amd64 go build -ldflags="-s -w" -o adblog-linux-amd64 .
GOOS=linux   GOARCH=arm64 go build -ldflags="-s -w" -o adblog-linux-arm64 .
GOOS=windows GOARCH=amd64 go build -ldflags="-s -w" -o adblog.exe .
GOOS=darwin  GOARCH=amd64 go build -ldflags="-s -w" -o adblog-darwin-amd64 .
GOOS=darwin  GOARCH=arm64 go build -ldflags="-s -w" -o adblog-darwin-arm64 .
```

Running `./adblog` with no arguments creates `./adblog.json` if missing, discovers devices via `host:track-devices`, starts the 6 default streams and serves the console at `http://127.0.0.1:8088`.

### Default streams (fresh config / "恢复默认流")

| name | cmd | timeout | kind |
|---|---|---|---|
| `logread` | `logread -f` | `60s` | follow (idle timeout 60s) |
| `kmsg` | `cat /proc/kmsg` | `0` | follow (no idle timeout) |
| `dmesg` | `dmesg` | `0` | one-shot snapshot |
| `meminfo` | `cat /proc/meminfo` | `0` | one-shot snapshot |
| `df` | `df -Th && mount` | `0` | one-shot snapshot |
| `vendor_info` | `cat /etc/vendor_info` | `0` | one-shot snapshot |

A snapshot stream becomes `state=done` after the command exits and is not repeated. If a target lacks a file (e.g. `/etc/vendor_info`) the snapshot just records the command's error text.

### CLI flags

Only three flags; everything else lives in the web UI or `adblog.json`:

| flag | default | meaning |
|---|---|---|
| `-config <path>` | `./adblog.json` | config file path (created with defaults when missing) |
| `-http <addr>` | `http` from config (`127.0.0.1:8088`) | listen address for this run; `-http ""` disables the web console |
| `-host-ts` | `host_ts` from config | force host timestamps on (`-host-ts=false` forces off) for this run |
| `-h` | | help (API, layout, examples) |

> Note: `-http` / `-host-ts` are per-run overrides, but saving from the web UI submits the in-memory config, so those overridden values get persisted into `adblog.json` on the next save.

### `adblog.json`

See the Chinese section above for the full annotated table; the JSON keys and defaults are:

```json
{
  "server": "127.0.0.1:5037",
  "out_dir": "log",
  "buf_size": 65536,
  "rotate_mb": 20,
  "max_files": 0,
  "timeout": "60s",
  "sync": "20s",
  "stats": "60s",
  "progress": "10s",
  "use_exec": true,
  "auto_restart": false,
  "watch": true,
  "host_ts": true,
  "event_markers": true,
  "adb_path": "adb",
  "restart_threshold": 3,
  "restart_cooldown": "30s",
  "backoff_min": "1s",
  "backoff_max": "10s",
  "dial_timeout": "5s",
  "exit_timeout": "20s",
  "http": "127.0.0.1:8088",
  "serials": [],
  "aliases": {},
  "streams": [
    {"name": "logread", "cmd": "logread -f", "timeout": "60s", "rotate_mb": 0, "max_files": 0},
    {"name": "kmsg", "cmd": "cat /proc/kmsg", "timeout": "0", "rotate_mb": 0, "max_files": 0}
  ]
}
```

Key points:

- `out_dir` is a **prefix**; the real directory is `<prefix>_<local start timestamp>` and the timestamp is never stored in the config. Changing the prefix moves all streams to a new directory. Legacy values ending in `_YYYYMMDD_HHMMSS` are migrated back to the prefix automatically.
- Per-stream fields: `name` (also the sub-directory, invalid characters replaced, duplicates get `_2`, `_3`), `cmd`, `timeout` (empty = inherit global, `0` = no idle timeout), `interval` (repeat a non-blocking command every N **seconds**, a JSON number, default `0` = no repeat), `rotate_mb` / `max_files` (`0` = inherit global).
- `serials` is a whitelist (empty = all online devices); `aliases` is display-only.

### Web console

`http://127.0.0.1:8088`; every label and hint is bilingual (Chinese / English) and the page refreshes every 3 seconds (the table is only re-rendered when data changed, inputs are never rebuilt by the poller).

- **Live monitor**: per stream `抓取中 (capturing) / 重连中 (reconnecting) / 已抓完 (done)`, rate (KB/s, 2s sample), total size, reconnect count, last error, full current file path. A yellow banner appears when the server becomes unreachable.
- **Operations**: `立即保存所有LOG` (Flush+fsync all active streams), `恢复默认流` (reset to the 6 presets and apply).
- **Config form**: globals, device aliases / whitelist, stream CRUD, `保存并热更新` (validate → atomic write → hot apply), `撤销未保存的修改`, `填入内置默认值` (fill built-in defaults, keeping aliases/whitelist). Each field has a one-line hint and explains that inputs show the *current effective value* while "内置默认" means the built-in default for a new config.

### HTTP API

| method / path | meaning |
|---|---|
| `GET /` | embedded console page |
| `GET /api/status` | JSON: `time/uptime_sec/goroutines/server/out_dir/host_ts/event_markers/devices[]/problems[]`; device: `serial/alias/state/managed/streams[]`; stream: `name/cmd/timeout/interval/state/rate_kbs/total_bytes/reconnects/last_error/file/path`; `problems[]` holds readiness diagnostics (`code/level/text`, e.g. `adb_server_unreachable`, `adb_binary_missing`, `no_devices`, `device_not_ready`, `whitelist_excludes_device`) |
| `GET /api/config` | current config (same as `adblog.json` on disk) |
| `PUT /api/config` | validate → atomic save (temp file + rename) → hot apply; returns `{"ok":true,"config":{...}}` or 400 with a reason |
| `GET /api/defaults` | built-in defaults used by "填入内置默认值" |
| `POST /api/sync` | Flush+fsync all active streams, returns `{"ok":true,"synced":N}` |
| `POST /api/preset` | reset `streams` to the 6 presets, save and apply |

### Output layout

```
<out_dir>_<YYYYMMDD_HHMMSS>/<serial>/<stream>/<stream>_<YYYYMMDD_HHMMSS>_<seq>.log
```

The directory timestamp is the local start (or prefix-change) time; each restart creates a new `<prefix>_<timestamp>` directory and leaves old ones untouched. The file timestamp is the rotation time; `<seq>` is a per-process counter. `serial` and `stream` have unsafe characters replaced with `_`.

### Hot reload semantics

| change | effect |
|---|---|
| stream `cmd` / `name` / `timeout` (including inherited global `timeout`), `interval`, `use_exec`, `out_dir` prefix | restart only the affected streams (old connection closed, new file); other streams stay connected |
| `rotate_mb`, `max_files`, `host_ts`, `event_markers` | applied live to running writers, no reconnect |
| `sync`, `stats`, `progress`, `backoff_*`, `dial_timeout`, `auto_restart`, ... | take effect immediately on the next check / connect / tick |
| `aliases` | live in the UI |
| `serials` whitelist | devices are started/stopped according to the current list immediately |
| saving the config | re-runs `done` one-shot streams once |

### Build and test

```bash
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

Tests need no real hardware; they use an in-process fake ADB server (track-devices pushes, failure injection, one-shot commands, streaming).

### Diagnostics when a prerequisite is missing

The tool only needs two things: **a running adb server** and **adbd on the device**. When one is missing, the console logs a single `hint: ...` line explaining what is wrong and how to fix it, the web console shows the same text in a banner (`/api/status` → `problems[]`), and the banner disappears automatically once the condition clears:

| condition | problem code | what the hint tells you to do |
|---|---|---|
| adb server unreachable (not running / wrong address) | `adb_server_unreachable` | run `adb start-server` (or start the adb server your device tools use), fix `server` in the config, or enable `auto_restart` with a valid `adb_path` |
| `auto_restart` on but adb binary not found | `adb_binary_missing` | install Android platform-tools (adb on PATH) or set `adb_path` to the full path of adb |
| adb server up but no device at all | `no_devices` | check the USB cable and that adbd runs on the device; `adb devices` should list it as `device` |
| device is `unauthorized` / `offline` / `recovery` | `device_not_ready` | fix per state (confirm ADB authorization on the device / replug / restart adbd); capture starts automatically once it is `device` |
| device online but excluded by the whitelist | `whitelist_excludes_device` | tick the device in the UI or clear `serials` (empty = capture every online device) |

### FAQ

- **Closing the window vs Ctrl+C**: both now take the graceful path (Windows `CTRL_CLOSE_EVENT` is handled like Ctrl+C: Flush+Sync+Close plus device side cleanup; Windows kills the process after ~5s, so the handler waits at most 4s — Ctrl+C remains the safest). Only a hard kill / power loss (Task Manager end task, `taskkill /F`) skips cleanup; leftovers are removed on the next start of that stream via `/tmp/adblog_<stream>.pid`.
- **Why do `df` / `dmesg` run only once?** They are non-blocking commands; the stream is marked `done` after exit. Save the config again (or edit the stream) to re-run.
- **How to run `df` / `dmesg` periodically?** Set `interval` on the stream to a number of seconds (e.g. `10`): the command re-runs every interval, appending to the same log file with a `RUN` marker before each run while the stream stays `up`.
- **No device / no online event?** Check the adb server address, that the device state is `device` (`offline/unauthorized` are ignored), `watch` is enabled or the serial is in `serials`.
- **Cannot overwrite `adblog.exe` on Windows**: stop the running instance first.
- **Orphans left by older versions**: `logread -f` processes started by builds without PID tracking are not in the pid file; clean them once manually (e.g. `kill $(pidof logread)`); from then on the collector manages them.
