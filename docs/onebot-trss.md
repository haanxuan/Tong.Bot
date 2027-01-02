# Tong.Bot 与 TRSS-Yunzai 的 OneBot V11 对照

依据只读的 `plugins/adapter/OneBotv11.js`，不含 QQ 频道。适配器内有 **56 个不同的非频道 action 名称**，均在 Tong 注册；不代表每个远端操作都能成功。`send_group_sign` 是 `set_group_sign` 的别名。没有拼接出的额外 action；动态入口 `bot.sendApi(action, params)` 原样发送调用方提供的名字，插件自选动作不属于适配器固定调用集。`getChatHistory`、`sendMsg`、`recallMsg` 和 `fs.*` 等是 JS 包装方法，不是要另注册的 action。`_set_model_show` 仅列出，行为不变。

## 请求与结果

- `sendApi` 发送 `{action,params,echo}`，无参数时为 `{}`，未赋值的 JS 字段经 JSON 序列化后省略。云崽以非空 ULID 关联响应；Tong 为已解析请求原样保留 `echo`（包括失败、队列满及结构化值）。无法解析的 JSON、传输拒绝、连接断开不保证有动作响应。
- 云崽接受数字 `retcode` 0 或 1，其他值按 `msg || wording` 抛错，原响应在 `error`。Tong 正常成功为 `status=ok,retcode=0`，失败含 `status=failed,retcode,message,wording`。不要把含部分 `data` 的失败当作成功。此表没有靠提前返回 1 来延长处理的动作。
- 云崽用 Proxy 优先读 `data[prop]`，再读顶层。例如 `.message_id`、`.url`、`.clients`、`.cookies`、`.token` 可取自 `data`。下表“透传”表示适配器不再解包；返回结构以[运行时目录](onebot-runtime-catalog.json)为准。表中 `?` 表示可省略，`=` 表示默认；`G` 是 `group_id`，`U` 是 `user_id`，`M` 是 `message_id`。QQ 号是正 uint32，消息索引是本账号正整数，均可用十进制字符串。布尔参数接受布尔值及字符串 `true`/`false`；文件标识、请求 flag 与资源 ID 保留为字符串。这里列的是适配器用到的参数，非 Tong 的所有扩展。

| action | 适配器传参 / Tong 默认 | 读取或限制 |
|---|---|---|
| `send_msg` | G 或 U，`message` 段数组 | `.message_id`；按是否给群号选路 |
| `delete_msg` | M | 透传；数组由云崽逐项撤回并逐项捕获错误 |
| `get_msg` | M | `.data.message`；按本地 ID 查 |
| `get_group_msg_history` | G，`message_seq? count=20 reverseOrder=true` | `.data.messages[].message` |
| `get_friend_msg_history` | U，同上 | `.data.messages[].message`；需区分 NT 序号 |
| `get_forward_msg` | M | `.data.messages[].message`；数值或十进制字符串查本地转发，其他字符串为资源 ID；纯数字资源请显式传 `id` |
| `send_private_forward_msg` | U，`messages` 节点数组 | `.message_id`；另返回 `res_id/forward_id` |
| `send_group_forward_msg` | G，`messages` 节点数组 | 同上 |
| `get_friend_list` | 无 | `.data` 数组，按 `user_id` 建表 |
| `get_stranger_info` | U，`no_cache=false` | `.data`，缓存好友资料 |
| `get_group_list` | 无 | `.data` 数组，按 `group_id` 建表 |
| `get_group_info` | G，`no_cache=false` | `.data`，含可用的 `owner_id/max_member_count` |
| `get_group_member_list` | G | `.data` 必须是数组，逐项按成员身份缓存 |
| `get_group_member_info` | G，U，`no_cache=false` | `.data`；核对 `user_id/group_id`，用 `role` 推导权限 |
| `set_qq_profile` | 透传 profile；`setNickname` 传 `nickname` | 透传；Tong 识别 `nickname/personal_note` 字符串、`sex` 0–2 |
| `set_qq_avatar` | `file` | 透传 |
| `send_like` | U，`times=1` | 透传；1–20 |
| `set_group_name` | G，`group_name=""` | 透传 |
| `set_group_portrait` | G，`file` | 透传 |
| `set_group_admin` | G，U，`enable=true` | 透传 |
| `set_group_card` | G，U，`card=""` | 透传 |
| `set_group_special_title` | G，U，`special_title="" duration=-1` | 部分支持；只确认永久写入，其他整数报 `GROUP_TITLE_DURATION_UNSUPPORTED`，不下发 |
| `send_group_sign` | G | 透传；规范名 `set_group_sign` |
| `set_group_ban` | G，U，`duration=1800` | 透传；秒，0 解禁，上限 30 天 |
| `set_group_whole_ban` | G，`enable=true` | 透传 |
| `set_group_kick` | G，U，`reject_add_request=false` | 透传 |
| `set_group_leave` | G，`is_dismiss=false` | 部分支持；解散报 `GROUP_DISMISS_UNSUPPORTED` |
| `_send_group_notice` | G，`content`，展开 opts（`image? pinned? type? send_to_new_members? is_show_edit_card? tip_window_type? confirm_required?`） | 透传；依赖 Web 权限 |
| `_get_group_notice` | G | 透传，默认公告数组 |
| `download_file` | `url`，`thread_count? headers?` | 透传 `data.file` 临时句柄；单流，忽略并发提示。headers 支持字符串值对象、`k=v` 行或行数组 |
| `upload_private_file` | U，`file`，`name` 默认 basename | 发送后有 `.message_id`，另有 `file_id/uploaded/published` |
| `get_private_file_url` | U，`file_id` | `.url` |
| `upload_group_file` | G，`file`，`name` 默认 basename，`folder?` 默认根目录 | `fs.upload`；`file_id/uploaded/published`，发布后有业务号与随机数，不保证 `.message_id` |
| `delete_group_file` | G，`file_id`，`busid=102` | `fs.rm`，透传；应使用文件列表给出的业务号 |
| `create_group_file_folder` | G，`name` | `fs.mkdir`，透传 `result/groupItem` |
| `get_group_file_system_info` | G | `fs.df`，透传容量和数量 |
| `get_group_files_by_folder` | G，`folder_id` | `fs.ls` 有目录时；透传 `files/folders` |
| `get_group_root_files` | G | `fs.ls` 无目录时；透传 `files/folders` |
| `get_group_file_url` | G，`file_id`，`busid=102` | `fs.download`，透传 `data.url` |
| `delete_friend` | U | 透传，随后刷新好友列表 |
| `set_friend_add_request` | `flag approve=true remark=""` | 透传；同意后才设置非空备注，失败保留已完成审批 |
| `set_group_add_request` | `flag sub_type="add" approve=true reason=""` | 透传；事件回调使用原 `add/invite`，`type` 为 Tong 别名，不得冲突 |
| `get_group_honor_info` | G | 透传，`type` 默认 `all` |
| `get_essence_msg_list` | G | 透传，默认数组，有 `content` 与本地消息标识 |
| `set_essence_msg` | M | 透传，需群消息上下文 |
| `delete_essence_msg` | M | 同上 |
| `get_group_todo_list` | G | `.data` 数组，解析每项 `message` |
| `set_group_todo` | G，M | 透传，校验消息所属群 |
| `complete_group_todo` | G，M | 同上 |
| `cancel_group_todo` | G，M | 同上 |
| `_set_model_show` | `model model_show` | 连接时尝试，云崽忽略失败 |
| `get_login_info` | 无 | `.data`，`user_id/nickname` |
| `get_online_clients` | 无 | `.clients`；连接及客户端状态通知时读取 |
| `get_version_info` | 无 | 展开 `.data`；`app_full_name` 缺省时使用 `app_name/app_version` |
| `get_cookies` | `domain` 字符串 | `.cookies`；先请求 `qun.qq.com`，再逐个请求其他 QQ 域名，保留域名限制及远端拒绝 |
| `get_csrf_token` | 无 | `.token` |

## 历史与消息 ID

```json
{"action":"get_group_msg_history","params":{"group_id":"42","message_seq":"301","count":10,"reverseOrder":false},"echo":"history-1"}
```

此例从群序号 301 开始向更新方向取，不要求数据库存在 ID 301。`true` 为包含锚点向旧查，`false` 为包含锚点向新查；返回数组始终按时间线正序。无锚点时从最新向旧查，群读 `last_sequence`，私聊用时间和随机数漫游。`count` 为 0–200，0 只校验参数，返回 `source=not_queried` 和原游标。数字字符串也适用。

- `message_id` 和普通消息的 `real_id` 指向同一条本账号本地记录。`get_msg` 的远端精确定位另用 G + `message_seq` 或 U + `nt_sequence`。转发节点的标识来自节点本身，不可当作外层本地 ID 撤回。
- 私聊 `message_seq` 是消息头序号，不是 `nt_sequence`。仅在同一会话有唯一索引且能取得正 NT 序号时查窗口；缺行、重号、缺 NT 分别报 `HISTORY_SEQUENCE_NOT_FOUND`、`HISTORY_SEQUENCE_AMBIGUOUS`、`HISTORY_NT_SEQUENCE_MISSING`。知道 NT 值的调用者可以直接传 `nt_sequence`。不能用 `message_id` 或 `client_sequence` 猜 NT。
- 0 表示未指定。多个非零锚点（即使数字相同）报 `HISTORY_ANCHOR_CONFLICT`。`reverseOrder` 与 `reverse_order` 同传须一致，否则 `HISTORY_DIRECTION_CONFLICT`。`cursor` 绑定账号、会话和方向，不与非零锚点混用；续页建议只传会话、`count` 和 `cursor`。
- 离线返回 `source=local_index,partial=true`，远端游标不做离线回退。无锚点或传 `message_id` 时仍按时间、本地 ID 排序。指定非零 `message_seq` 或 `nt_sequence` 必须能定位本地记录：跨秒按时间，同秒按群序号或私聊 NT 序号，序号相同时按本地 ID。与锚点同秒且缺少有效序号的记录无法判定方向，不纳入该页；仍可按本地 ID 查询。两种方向均包含锚点，续查时请沿用同类锚点并按本地 ID 去重。
- 在线沿用每次最多 12 页/窗口；普通失败或超时有进度时保留 `data.messages` 与首个未完成窗口的 `next_cursor`，显式续查可能重叠，按本地 ID 去重。云崽包装方法只取 `messages`，需要游标时直接调用 `sendApi`。

## 消息段、事件和防回环

- 云崽收 `{type,data}` 段并摊平，发送时把 `at.qq`、`reply.id` 字符串化。普通引用传本地 ID；Tong 校验会话，群引用使用 QQ 群序号，私聊引用使用客户端序号；撤回另需原消息上下文，私聊使用 NT、客户端序号等。缺上下文不伪造。转发节点 `node.data={uin,name,time?,content}` 对应 `user_id/nickname` 别名，`content` 保留文件；私聊每节点至多一个文件。
- 云崽 `sendMsg` 先发转发，再逐文件上传，最后发剩余普通段，合并结果仅收集存在的 `.message_id`。这不同于 Tong 单次混合发送的有序分批。云崽剥离 `file://` 后的路径须由 Tong 所在系统可读；Windows 路径不会自动映射到 Linux。内联媒体还受 12 MiB 动作体和各类媒体限制。
- 历史、精确回查、待办补查只入库，不广播。SQLite v4 在立即事务内标记仅历史入库的新行，首次真实推送或确认发送才领取一次发布权；重复推送、重连和再次回查不重发，别名复用原 ID。旧库无法判断是否已发布的行保持去重，升级不重放。这是提交后的至多一次广播，不是客户端收妥保证；断线或提交后进程退出不补发。
- `send_msg`、`send_private_msg`、`send_group_msg`、私聊文件和最终转发卡片在 QQ 接受且本地索引成功后发布 `message_sent`。自身其他设备消息以真实推送为准；群文件发布不凭上传结果生成聊天事件。私聊 `user_id=self_id`，`target_id` 表示对方。相同会话、发送者、时间、随机数及群序号/私聊 NT 序号匹配时合并；私聊一侧缺 NT 时仅比较同域客户端序号并保留已知 NT。
- **自动回复连接建议显式设置 `reportSelfMessage:false`**。原默认值为 true；每个 WS / HTTP POST 连接分别过滤，须订阅 `message`。Tong 不对自身事件执行 HTTP 快速回复。此版云崽会把 `message_sent` 改成 `message` 交给插件；开启时插件须排除 `user_id == self_id`，Tong 无法识别插件作为新 action 主动发起的循环回复。
- 群成员按 `user_id/group_id` 验证，`role` 只认 `owner/admin/member`，未知不猜。撤回未命中时使用 `message_id=0,message_id_available=false`；表情回应仅在可解析时补本地 ID、操作人。群增减、管理员、戳一戳等及请求结构见[事件表](onebot-v11.md#事件)。好友 `flag` 为来源 UID，群请求原样回传 `flag/sub_type`；不从消息段合成 `group_upload`、`offline_file` 或其他未证实通知。

## 60 秒边界和验证

1. 云崽从发出请求起约 60 秒未匹配响应会终止整条 WS。Tong 的 `requestTimeoutSeconds` 用于传输（如 WS 写、反向握手和 HTTP POST），不是动作预算。普通 QQ 交换单次常用 15 秒；HTTP 媒体连接 5 秒、单次读取 20 秒，均非多步总耗时。
2. WS 的两种历史、`get_msg/get_forward_msg`、好友/群/成员列表、群资料、成员资料、陌生人资料和群待办查询采用 55 秒执行预算，给回包留时间，不保证排队、序列化和传输后仍在 60 秒内。其他非流动作及 HTTP 非流动作保留 300 秒总预算。混合发送分批阶段另限 260 秒，群文件段等待匹配推送最多 20 秒。大文件、下载、多层合并转发、分批写及多步 Web 请求仍可能超过云崽限制。
3. WS 断开会丢弃当前连接的动作流并取消未完成等待，已开始的 SQLite 提交可完成；已写入 QQ 的动作结果可能未知，**不自动重发**。收到失败时检查 `delivery`、`completed_operations`、`completed_message_ids`、`uploaded_resources`、`uploaded_resource_stages`、`upload_delivery`、`batch_delivery`、`res_id/forward_id` 等。断开后无法回送失败帧，先核对聊天记录和文件列表再决定下一步。
4. 本地合成测试不能证明 QQ 一定回推。真机验收时用同账号两条连接分别开关上报，逐个发送群/私聊普通消息、文件、合并转发并从其他设备发送；检查开启方每条仅一次、关闭方无自身事件，核对回执与回推时间、随机数、群/NT 序号、稳定 ID 和撤回效果。群文件应另核实是否产生可匹配的实际推送。不要为验证盲发、重试未知写入或默认解散群。
