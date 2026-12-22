# BunkrDL — 状态与已知限制

## 当前功能（v4 · 轻量 WebUI）

- **纯浏览器 WebUI**（彻底移除 `pywebview` / WebView2 依赖）：支持 `python -m bunkrdl app`、双击 `bunkr-app.pyw` 或 `python -m bunkrdl web --open` 自动拉起本机服务并打开默认浏览器，单实例复用已有端口；网页顶栏提供“停止服务”安全退出。
- **大相册流畅分页与增量刷新**：前端拆分为零构建静态资源（`bunkrdl/static/`）；SQLite 启用 WAL 模式与索引，后端提供服务端分页/筛选/搜索/排序（`GET /api/albums/{id}`），默认每页 100 行，轮询只拉 `/api/state` 并在事件触发时按需刷新当前页，消除 5,000+ 文件相册卡顿。
- **跨页全选与批量操作**：本页全选后可一键切换“选择全部 N 个”，批量接口通过 `select_matching` 在服务端定位目标，不受请求体大小限制；修复下载/调度热路径全表扫描。
- **体验增强**：左栏支持单行添加与多行批量粘贴导入（`/api/albums/batch`）；支持相册增量刷新（`/api/albums/{id}/refresh`）；顶栏“设置”抽屉可直接读写 `config.toml`（`/api/settings`）并即时生效并发配置。
- **2026-12-07 审查加固轮**：默认端口固定为 `8766`（与 YTDL `8767` 错开）并同步 [README.md](README.md) 与 [DESIGN.md](DESIGN.md) 至 v4；`retry_failed` 改为按操作批量入队、`download_once` 复用相册文件名缓存并改用 `get_album_meta`；冷却试探恢复统一错开全通道并加锁 `_clients`；抽取公共 UTC `parse_retry_after`；WebUI 增加 `Origin`/`Sec-Fetch-Site` 校验、收紧 CSP 去掉 `'unsafe-inline'`、设置抽屉支持运行期热更新节流与冷却参数；修复前端冷却进度条恒 0% 与剩余分钟长小数 Bug；全量离线测试 **647 项通过**，`scripts/check.ps1` 4/4 通过。
- **2026-12-12 网络稳定性与 WebUI 升级轮**：针对慢 CDN 节点 `ReadTimeout`、代理波动后的僵死连接池（`SSLError`/`ProxyError`）与 5xx 网关错误，新增 `BunkrClient.reset_session()` 在瞬时重试/瞬时失败/恢复运行时重建连接池，将 `500/502/504/520–524` 归为 `TransientError`，`read_timeout` 默认放宽至 `60s`，单文件瞬时重试升级为 2 次渐进退避（`3s → 8s`），解析阶段节流支持 `stop_event` 即时中断，`fail_pause_after`（1–20）支持配置与运行期热更新；WebUI 修复暂停按钮三态样式，补齐“图片/视频”筛选芯片真实计数，新增相册级**失败原因/主机汇总条**、顶栏**并发快捷调节**、分页**首页/末页/页码跳转**、下拉菜单点击空白/Esc 自动收起，并修复 `<900px` 窄屏左栏与筛选条裁切；全量离线测试 **670 项通过**，`scripts/check.ps1` 4/4 通过。
- **2026-12-14 全面复盘与 P0/P1 重构轮（8 路 `pi` 并行 + 双路交叉复核闭环）**：① 根治 `112f23f` `_ALBUM_HOST` 解析前整册误杀，改为按真实跳转 host 判定、过期重置 `stalls`、排除 `ConnectTimeout`，并升级为**节点级延后重排（最多 2 次，节点恢复即提前唤醒）+ 跨相册公平轮转**；② 根治 5 处错误信息滞留（`#notice` 可关闭/5s 自动消/轮询恢复清红字、文件行 `queued`/`active` 屏蔽旧红字、`_forget` 清自动暂停与 `dismiss-pause` 门控、`_failures` 剪枝与次级面板切换清理、设置抽屉报错本地展示）；③ 突破吞吐与稳定性瓶颈：`RequestThrottle` 改按 host 分桶、`api_urls`/`sign_urls` 支持候选切换、实例内短 TTL 签名缓存、同波并发 429 按 epoch 合并、`resume_all` 改 `_session_epoch` 延迟重建、`web.py` 连接表加锁/SSE 独立 16 槽位/空闲看门狗检查 `_inflight`；④ 存储与配置治理：`config.toml` 改为稀疏 diff 保存、`default_home()` 裂脑防护、SQLite schema 升至 v2（`files.last_action` 迁移清理 `meta` 膨胀、删冗余索引、`BEGIN IMMEDIATE`、`PRAGMA optimize`）、收敛旁路 SQL 并新增 `bunkrdl migrate-home`、补齐 CDN 死节点健康条与全局队列抽屉及按失败原因跨页筛选；全量离线测试 **764 项通过**，`node --check` 与 `scripts/check.ps1` 4/4 通过。
- **2026-12-22 Windows 长路径加固**：按下载根目录到目标文件的完整路径计算命名预算；深路径下只缩短文件名主干或相册标题，保留扩展名、相册 ID、重名后缀与 `.bunkrdl.part`/`.json` 余量，相册目录同时为内部文件预留空间。普通短路径及非 Windows 不改变既有命名；深到无法保留最小文件组件时明确报错。全量离线测试 **772 项通过**，`scripts/check.ps1` 4/4 通过。
- **原有防风控与核心能力保留**：图片默认 2（1–6）、视频默认 1（1–3）分通道并发与 0.7 秒请求间隔；连续失败（默认 3，可调 1–20）或人机验证暂停；429/503 出口 IP 冷却指数退避（120→900 秒）与 4 次熔断；“检查外部下载文件夹”回检、`handback` 回退、清除记录（不动磁盘文件）、CLI 共用状态库与跨进程任务锁。

## 设计约束

- 不绕过人机验证；签名直链 2 小时过期，重新下载一律重新签名。
- 内容无法自动确认的文件不记为完成，由用户手动确认。
- 状态库与下载目录在仓库外（`~/.bunkrdl/`，兼容旧 `~/.workhub/bunkrdl/`；下载默认 `~/Downloads/bunkr/`），下载内容不进 Git。
- 用语统一：“下载链接”“链接已生成”“检查外部下载文件夹”。

## 已知限制 / 待办

- 外部工具遇同名文件另存为 `name (1)`、`name(1)`、`name_1` 时，检查外部下载文件夹按这三种后缀兜底匹配（仍需通过内容检查）；其他重命名方式需手动标为完成。
- 默认并发、限速与冷却参数基于有限的真实相册试验，可在顶栏快捷调节并发或在网页“设置”抽屉按网络环境调整。
