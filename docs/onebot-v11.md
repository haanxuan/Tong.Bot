# Tong.Bot OneBot v11

OneBot 由 Rust `crates/server/src/onebot.rs`、`onebot/` 和 `onebot_net.rs` 实现。管理台调试、HTTP API 和 WebSocket 共用同一动作注册表与账号运行时。

## 能力与合同

- [动作支持矩阵](ONEBOT11_MATRIX.md)：逐项动作、参数、实现位置和边界。
- [TRSS-Yunzai 调用对照](onebot-trss.md)：非频道 action、消息序号、自身消息防回环及 60 秒限制。
- [协议与执行说明](ONEBOT11.md)：SSO、消息、分页、结果语义和验证记录。
- [迁入与实现证据](tong-api-support.md)：来源、增量实现及验收范围。
- [运行时目录快照](onebot-runtime-catalog.json)：规范动作、别名、参数和返回 schema；在线实例以 `GET /admin/api/catalog` 为准。

`docs/onebot-actions.json` 和 `docs/onebot-local-extensions.json` 在编译时合并到服务中，构建与 Docker 镜像都需要这两个文件。未知动作、无效参数和缺少运行条件返回明确失败。支持声明按有效合同判断，不表示每种账号权限和网络条件都能成功。

目录包含 38 个官方公开标准动作和第三方扩展；名称已注册不等于标准全部符合，不能将本地合同的“已实现”计数当作认证结果。

## 连接与鉴权

在管理台为账号配置 HTTP API、正向 WebSocket、反向 WebSocket 或 HTTP 事件上报。每条连接拥有独立凭据、监听/目标地址和启用状态，保存后应用，重启后恢复。管理端口提供 `/admin/api`，外部 OneBot 使用所配置连接的地址与端口。

管理会话使用 Cookie、Origin 和 CSRF 校验；OneBot 连接使用自己的 Access Token，HTTP 事件上报可配置 HMAC Secret。管理 Cookie 不替代 OneBot token，签名服务凭据也不作为 OneBot token。

动作调用使用 `{action,params,echo}`；结果及 `echo` 由共享分发器返回。对已经开始的业务请求，失败或超时可能意味着结果未知；调用方应按返回字段判断，不能自动重发消息、审批或其他写操作。完整配置步骤见 [网页配置](onebot-web-config.md)。

正向 WS 支持标准 `/api`、`/api/`（仅动作）、`/event`、`/event/`（仅事件）与 `/`（通用）；`/ws`、`/universal` 为通用兼容入口。HTTP 与 WS 的凭据由对应监听器固定选择，不依据客户端路径或伪造请求头切换。

各 HTTP POST / WS 连接独立投递，不承诺“等待 HTTP POST 快速操作完成后才发 WS”的跨连接顺序；这是与官方文档描述的已知差异，慢接收端不会阻塞其他连接。

## 消息兼容

普通私聊消息中的 `at` 段会转换为普通文字 `@QQ号 `（`qq=all` 为 `@全体成员 `），保留相邻消息段的内容和顺序，不解析群成员 UID，也不发送群聊专用的提醒元数据。`auto_escape=false` 时，CQ 字符串和结构化消息段行为一致；群聊 `at` 不受影响。

合并转发参数支持 `news:false`，与省略 `news` 一样自动生成预览。显式 `news:[]` 仍表示空预览，自定义 `[{"text":"预览文字"}]` 保留；其他非法类型仍返回参数错误。

## 音乐卡片

音乐卡片：支持 `music` 消息段，包括平台歌曲 ID（如 `{"type":"music","data":{"type":"163","id":"185"}}`）以及自定义音卡（`type: "custom"`，必填 `url`、`audio`、`title`，可选 `image`、`content`）。也兼容带平台名、无 ID 的自定义数据；有 ID 时优先按平台歌曲处理。`content` 映射为音卡 API 的 `singer`。群聊、私聊、临时会话、混合文件消息和合并转发节点共用转换流程，CQ 字符串同样支持。

在管理台“系统设置 → 音乐卡片”设置全局音卡 API，留空使用 `https://api-arksign.9e.nz:442/music_card/card?key=snowluma-wing-tong`。可填写完整 HTTP(S) 路径和 query；保存立即生效，所有账号共用，配置写入私有目录的 `music.json` 并在重启后恢复。该配置独立于 Tong.sign 登录签名服务。

发送时向音卡 API POST JSON，再将返回的原始 UTF-8 JSON 卡片按现有 LightApp 协议压缩编码。单次请求超时 15 秒，卡片上限 64 KiB。HTTP 错误、错误响应对象或畸形卡片会返回 `MUSIC_SIGN_*` 和 `delivery: "not-sent"`，不自动重试或回退未签名卡片；混合消息中已完成的发送仍由 `completed_message_ids` / `batch_delivery` 表示。自动化测试验证参数、HTTP、配置及编码，实际 QQ 展示和播放需要真实客户端验证。

## 事件

群聊和私聊消息可带顶层扩展字段 `sub_appid`（正整数）。它来自该条消息发送端的 QQ 客户端标识，可通过 `get_msg` 回读。推送或历史消息没有提供有效标识时字段缺省，不能据此推断其他消息的客户端版本。

消息、通知、请求和元事件都由当前账号连接产生，按各连接配置的 `event_types` 过滤后投递。字段以 OneBot 11 为准，附加字段是本实现的可选扩展。

| 事件 | 关键字段 | 说明 |
| --- | --- | --- |
| `message`（群） | `time`、`self_id`、`post_type`、`message_type`、`sub_type`、`message_id`、`user_id`、`group_id`、`anonymous`、`message`、`raw_message`、`font`、`sender{user_id,nickname,card,role}` | `sender.role` 为 `owner` / `admin` / `member`；`card` 是群名片，`nickname` 是 QQ 昵称。扩展字段：`message_seq`、`message_random`、`client_sequence`、`nt_sequence`、`qq_message_id`、`completeText`、`unsupportedFields` |
| `message`（私聊） | 同上，`sub_type` 为 `friend` 或 `group`，另有 `target_id` | `sender` 只有 `user_id` 与 `nickname` |
| `message_sent` | `sender` 与消息事件同形 | 本地发送经确认并入库，或收到自身 QQ 消息推送；按稳定消息 ID 去重。按连接启用 `reportSelfMessage` 且订阅 `message` 才上报；云崽自动回复连接建议关闭。 |
| `notice` | `group_increase`(approve/invite)、`group_decrease`(leave/kick/kick_me)、`group_admin`(set/unset)、`group_recall`、`friend_recall`、群 `notify/poke` | 操作者未知时 `operator_id=0` 并标 `operator_id_available=false`；撤回未索引时 `message_id=0` 并标 `message_id_available=false` |
| 扩展通知 | 私聊 `notify/poke`（`peer_id`）、`group_msg_emoji_like` | 不属于官方 V11 标准通知 |
| `request` | `friend`、`group`(add/invite) | `flag` 可用于申请处理；好友附言保留推送值，群申请 `comment` 暂为空 |
| `meta_event` | HTTP POST：`lifecycle/enable`、`disable`；正/反向 WS：`lifecycle/connect`；两者都有 `heartbeat` | `status` 与 `get_status` 同源，`interval` 为毫秒 |

群聊和私聊的戳一戳均投递 `post_type="notice"`、`notice_type="notify"`、`sub_type="poke"`。`user_id` 是发起者，`target_id` 是被戳者。群聊带 `group_id`，私聊带会话对端 `peer_id`，即使自己戳自己也保留该对端。`action`、`action_img_url`、`suffix` 分别表示动作、动作图片地址和后缀，缺省为空字符串。原有 `raw_info` 仍包含动作和后缀。重复推送只投递一次，同一对用户连续戳可分别投递。仅当本账号发起且推送提供完整撤回信息时，事件才带 `poke_id` 和 `recall_mode`。

`sender.role`、`sender.nickname` 与 `sender.card` 并不都在推送里：群消息推送只带群名片，昵称和成员身份取自所属账号的群成员名单。默认优先复用有效缓存（最长 60 秒）；首次消息、缓存过期、重连或名单失效时，会读取真实名单，在补全 `sender.role` 后入库投递。可在账号配置中关闭“群消息 sender 优先使用缓存”，关闭后每次补全都请求新名单。

- 同群、同一私聊按接收顺序入库和发布；跨会话可独立完成。每账号收件窗口为 64 项，撤回等待前序消息入库。管理员升降、成员进出先使对应群的成员名单、群详情及账号群列表失效；旧查询不能回填，通知前尚未确认的消息不倒推新权限。其他群的成员名单继续有效。无法确定范围的写入或变更队列溢出时保守清空。
- 每账号最多保留 128 份成员名单和 16 份其他资料，按估算字节合计不超过 4 MiB，全部账号共享 32 MiB。优先淘汰一次性加载的冷数据，同级按最近访问顺序淘汰，访问不续期。超预算的查询仍返回结果，不驻留。这里的预算不包含在途分页、调用方持有的结果或进程其他内存。
- 同群并发的初始化、消息补全和 API 读取合并。每账号同时加载最多 4 个快照（成员名单最多 3 个），进程最多 16 个（名单最多 12 个）。名单中找不到发言人时，等待 200 毫秒后补查一次，缺人补查按群冷却 5 秒，群变更重置冷却。显式 `no_cache` 不复用旧快照。
- 群消息补全整体最多等待 8 秒，名单 API 读取期限为 18 秒。分页重复或瞬时队列压力最多重读一次；最后一个等待读者取消后停止分页。期间心跳、ACK 和控制推送继续处理。补全失败仍保留原消息，`role` 缺省，`card` 保留推送值，`nickname` 回退为该群名片。离线历史资料不能证明当前权限。

容量取舍、延迟分位数及本地模拟命令见[群消息与成员名单性能对照](roster-performance.md)。

当前不产生的标准事件：`group_upload`（群文件上传）、`group_ban`（群禁言）、`friend_add`、`notify/honor`、`notify/lucky_king`。这些通知尚缺 QQ 推送解码，未实现前不伪造。目标 UID 无法解析为数字 QQ 时不产生对应通知/请求；操作者未知不再丢弃已识别目标的事件。匿名群消息未解码，`anonymous` 为 `null`。

### QQ 掉线如何感知

官方 OneBot V11 **没有单独的 QQ 掉线 notice**。应用应观察 `meta_event_type="heartbeat"` 中的 `status.online`，或调用 `get_status`。`enable/disable` 表示 OneBot 连接启停，不代表 QQ 上下线；WS 的 `connect` 仅表示 WebSocket 建连成功。

连接第一次启动仍等待实例确认登录，避免扫码前用未知身份拨号。启动后 QQ 掉线、停止或重连不关闭已启用连接；心跳持续报告 `online=false`，状态变化额外触发心跳（事件唤醒，1 秒轮询兜底）。接收端缓慢或网络不可达时不能保证立即送达；WS 自身断开时应用也应判定失联。配置停用/删除/轮换、账号删除/迁移/身份更换及服务关闭才撤销连接。进程重启后仍等待确认登录，不假定历史账号在线、不重放历史事件。元事件遵循 `event_types` 过滤。

#### TRSS-Yunzai 掉线通知（Tong 扩展）

已确认上线的 QQ 连接异常结束时，Tong 额外发布一次 `bot_offline` 通知。WS 和 HTTP POST 通过 `event_types` 中的 `notice` 接收（默认启用），无需订阅心跳才能收到通知。例如：

```json
{
  "time": 1800000000,
  "self_id": 12345678,
  "post_type": "notice",
  "notice_type": "bot_offline",
  "sub_type": "",
  "tag": "账号下线",
  "message": "QQ 账号被强制下线，请检查手机 QQ 的登录设备（ACCOUNT_KICKED）",
  "code": "ACCOUNT_KICKED"
}
```

- `code` 标识本次连接首次断开的原因，如 `ACCOUNT_KICKED`（被踢）或 `CONNECTION_CLOSED`（连接断开）。`time` 是断开时的 Unix 秒，与 `lastDisconnect.at`（毫秒）对应，不是排空结束的时间。
- 先排空本次连接已接收的普通消息，再发布一次 `bot_offline`，不等待重连。排空期间主动停止会阻止重连，但不会撤销已发生的掉线。连续重试失败不重复通知，重新上线后再次断开会再次通知。
- 首次登录失败、未上线时等待验证、主动停止或退出、仅 OneBot 传输断开均不触发此通知。它不替代 `status.online`，也不重放；需要判断当前状态时用心跳或 `get_status`。
- `sub_type` 固定为空字符串，以兼容 TRSS 的 `system.offline.` 和 `system.offline`。插件只需监听其中一个，建议使用后者。发送群告警时请使用另一个仍在线且在目标群内的账号。

### HTTP POST 快速操作

成功的 2xx 响应可返回 JSON 对象，`Content-Type` 不强制。消息支持 `reply/auto_escape/at_sender/delete/kick/ban/ban_duration`；请求支持显式 `approve` 及对应 `remark/reason`。204、空响应、空对象不操作；非 2xx、非法 JSON 或非对象不执行。响应体最多 12 MiB；操作复用 `.handle_quick_operation` 身份校验和部分失败语义，失败不重放事件。HTTP `disable` 停用时尝试一次，最多额外等待 2 秒，强杀进程无法保证投递。

### 标准 API 补充与限制

- 群荣誉接受 `all/talkative/performer/legend/strong_newbie/emotion`，仍取决于真实 Web 会话及权限。
- 成员输出补齐 `sex/age/area/unfriendly/card_changeable/title_expire_time`。未知字段使用兼容默认值并以扩展 `unknown_fields` 标记，不持久化为真实资料；单成员补充信息优先。
- 成员 API 和已解析的群消息发送者额外提供 `is_owner` / `is_admin`，仅由真实 `role` 派生；群主同时具有管理员权限，角色未知时不伪造标志。上层框架仍需把成员 API 和消息中的角色正确写入自己的成员缓存。
- 群详情兼容数字群主 QQ 与 `owner_uid`，优先使用已有真实身份或成员名单，必要时进行有界 UID 查询补出 `owner_id`。补充查询失败时保留群资料，并返回 `owner_id_available=false` 和 `owner_error`，不使用假群主账号。
- 群人数上限优先采用 NT 群列表，旧群详情作为回退；`max_member_count_source` 和 `max_member_count_available` 标明来源及可用性。真实接口若报告现有人数超过上限，会保留原值并标记 `member_count_exceeds_max`，不猜测 1000/2000 等容量。群详情另提供头像 URL、群备注别名以及服务端实际返回的全群/本人禁言时间戳。
- `set_restart.delay` 为毫秒（0–60000），立即返回 `status=async, retcode=1`，保留 `echo`。
- `set_group_leave.is_dismiss=true` 明确返回 `GROUP_DISMISS_UNSUPPORTED`；`false` 走普通退群，不忽略解散参数、不冒充成功。
- `set_group_special_title.duration` 只确认永久值（省略或 `-1`）；其他整数返回 `GROUP_TITLE_DURATION_UNSUPPORTED`，不写入永久头衔。
- `get_image.file` / 未转换的 `get_record.file` 仍为资源 URL，而非标准本地路径；语音转换以 `converted_file` 上传句柄扩展返回。退群、头衔、图片与语音查询四项动作标记为部分支持。媒体工具、旧匿名功能及部分发送段仍有限制，见矩阵。

## 本地验证

```powershell
cargo test --locked -p tong-server
pwsh -File scripts/start-test-deployments.ps1
```

隔离部署与 HTTP 检查流程见 [验证记录](validation.md)。默认自动测试不进行真实 QQ 登录或消息发送。

协议参考：[OneBot 11 官方规范](https://github.com/botuniverse/onebot-11)。
