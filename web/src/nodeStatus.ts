import { GLOBAL_INSTANCE_ID } from './connectionModel';
import type { ConnectionView, NodeStatus } from './types';

export function isForwardListener(node: NodeStatus) {
  return node.transport === 'http_api' || node.transport === 'forward_ws';
}
export function nodeAvailable(node: NodeStatus) {
  return node.state === 'connected' || (node.state === 'partial' && node.connected === true) || (isForwardListener(node) && node.state === 'listening');
}
export function instanceOneBotStatus(instanceId: string, nodes: NodeStatus[]) {
  const related = nodes.filter(node => node.instanceId === instanceId);
  const connected = related.filter(node => node.state === 'connected');
  const httpAvailable = related.some(node => node.transport === 'http_api' && node.state === 'listening');
  const wsAvailable = related.some(node => node.transport === 'forward_ws' && node.state === 'listening');
  const available = connected.length > 0 || httpAvailable || wsAvailable;
  const active = related.filter(n => n.state !== 'disabled');
  const errors = active.filter(n => n.state === 'error' || n.error).length;
  const has = (state: string) => active.some(n => n.state === state);
  const state = !related.length ? '未配置节点' : !active.length ? '未启用' :
    errors === active.length ? '全部异常' : errors ? '部分异常' :
    available && has('reconnecting') ? '部分重连中' :
    connected.length ? `${connected.length} 节点已连接` : httpAvailable ? 'HTTP 接口可用' : wsAvailable ? 'WebSocket 监听中' :
    has('reconnecting') ? '重连中' : has('starting') ? '启动中' : has('waiting_login') ? '等待账号上线' :
    has('configured') ? '已配置' : '未报告';
  return { available, state };
}
/** Global reverse WS rows report per-account sockets; the summary must never enter exact-account logic. */
export function connectionStatusNodes(connection: Pick<ConnectionView, 'instanceId' | 'status'>): NodeStatus[] {
  const status = connection.status;
  if (!status) return [];
  if (connection.instanceId !== GLOBAL_INSTANCE_ID) return [status];
  return Array.isArray(status.accounts) ? status.accounts : [];
}
export function connectionNodes(connections: Pick<ConnectionView, 'instanceId' | 'status'>[]): NodeStatus[] {
  return connections.flatMap(connection => connectionStatusNodes(connection));
}
