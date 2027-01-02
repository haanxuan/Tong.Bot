import { stateName } from './display';
import type { InstanceStatus } from './types';

const unavailable = '暂无数据';
const date = (ms?: number | null) => ms == null ? unavailable : new Date(ms).toLocaleString('zh-CN', { hour12: false });
const secondsDate = (seconds?: number | null) => date(seconds == null ? null : seconds * 1000);
function duration(seconds?: number | null) {
  if (seconds == null) return unavailable;
  if (seconds < 60) return `${seconds} 秒`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)} 分钟`;
  return `${Math.floor(seconds / 3600)} 小时 ${Math.floor(seconds / 60) % 60} 分钟`;
}
function size(bytes: number) {
  if (bytes < 1024) return `${bytes} B`;
  const unit = Math.min(3, Math.floor(Math.log2(bytes) / 10));
  return `${(bytes / 1024 ** unit).toFixed(2)} ${['B', 'KiB', 'MiB', 'GiB'][unit]}`;
}
export function qqState(item: InstanceStatus) {
  if (item.transferSuspended) return '迁移已导出';
  if (item.online) return '在线';
  return ['online-verified', 'online'].includes(item.state) ? '离线' : stateName(item.state);
}
export function AccountDiagnostics({ item }: { item: InstanceStatus }) {
  const { diagnostics: d, messageDatabase: db, oneBotDelivery: reports } = item;
  const count = db?.messageCount != null ? `${db.messageCount} 条` : db?.countUpperBound != null ? `统计中，至多 ${db.countUpperBound} 条` : unavailable;
  return <details className="device-details"><summary>运行诊断</summary><dl>
    <dt>QQ 在线时长 / 累计重连</dt><dd>{item.online ? duration(d?.onlineSeconds) : '离线'} / {d?.reconnects ?? unavailable}</dd>
    <dt>最近掉线</dt><dd>{d?.lastDisconnect ? `${date(d.lastDisconnect.at)} · ${d.lastDisconnect.code}` : unavailable}</dd>
    <dt>接收消息 / OneBot 成功上报</dt><dd>{d?.receivedMessages ?? unavailable} / {reports?.sent ?? unavailable}</dd>
    <dt>广播积压次数 / 跳过条数</dt><dd>{reports ? `${reports.lagEvents} / ${reports.lost}` : unavailable}</dd>
    <dt>处理队列 / 峰值</dt><dd>{d ? `${d.queueDepth} / ${d.queuePeak}` : unavailable}</dd>
    <dt>资料补全超时 / 满载降级</dt><dd>{d ? `${d.messageTimeouts} / ${d.pressureTimeouts}` : unavailable}</dd>
    <dt>群名单命中 / 未命中 / 淘汰</dt><dd>{d ? `${d.memberHits} / ${d.memberMisses} / ${d.memberEvictions}` : unavailable}</dd>
    <dt>群名单实际查询次数</dt><dd>{d?.memberQueries ?? unavailable}</dd>
    <dt>消息库 / 记录数</dt><dd>{db ? `${size(db.bytes)} / ${count}` : unavailable}</dd>
    <dt>最早 / 最近消息</dt><dd>{db?.earliestTime != null ? `${secondsDate(db.earliestTime)} 至 ${secondsDate(db.latestTime)}` : unavailable}</dd>
    {db && <><dt>容量采样时间</dt><dd>{date(db.sampledAt)}</dd></>}
  </dl></details>;
}
