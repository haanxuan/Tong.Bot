-- V5：只保存旧回执的本地 ID、会话和客户端序号，不重写消息正文或触发最近会话重算。
-- 早期仅含历史的数据库可能还没有别名表。
CREATE TABLE IF NOT EXISTS message_aliases(identity TEXT PRIMARY KEY,id INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS legacy_private_receipts(
    id INTEGER PRIMARY KEY, peer INTEGER NOT NULL, client_sequence INTEGER NOT NULL
);

INSERT INTO legacy_private_receipts(id,peer,client_sequence)
SELECT id,peer,json_extract(event,'$.client_sequence') FROM messages
WHERE kind='private'
  AND json_extract(event,'$.message_seq')=json_extract(event,'$.nt_sequence')
  AND json_extract(event,'$.client_sequence')<>json_extract(event,'$.message_seq')
  AND json_type(event,'$.message_seq')='integer'
  AND json_type(event,'$.nt_sequence')='integer'
  AND json_extract(event,'$.nt_sequence') BETWEEN 1 AND 4294967295
  AND json_type(event,'$.client_sequence')='integer'
  AND json_extract(event,'$.client_sequence') BETWEEN 1 AND 4294967295
  AND json_extract(event,'$.message_type')='private'
  AND json_type(event,'$.self_id')='integer'
  AND json_extract(event,'$.self_id') BETWEEN 1 AND 4294967295
  AND json_type(event,'$.user_id')='integer'
  AND json_extract(event,'$.user_id')=json_extract(event,'$.self_id')
  AND json_extract(event,'$.target_id')=peer
  AND (
    json_extract(event,'$.post_type')='message_sent'
    -- 历史补全会把回执替换成 message。此时还必须有发送请求的 UUID v4，
    -- 先到的一方占用主身份，后到的一方保留在别名中。别名只做一次非关联查询。
    OR (json_extract(event,'$.post_type')='message' AND (
        (identity GLOB '????????-????-4???-[89ab]???-????????????'
         AND length(replace(identity,'-',''))=32 AND identity NOT GLOB '*[^0-9a-f-]*')
        OR id IN (SELECT id FROM message_aliases
                  WHERE identity GLOB '????????-????-4???-[89ab]???-????????????'
                    AND length(replace(identity,'-',''))=32 AND identity NOT GLOB '*[^0-9a-f-]*')
    ))
  );

-- 读取和合并使用同一份投影；只有命中的旧回执才需要修改返回的 JSON。
CREATE VIEW IF NOT EXISTS message_events AS
SELECT m.id,m.identity,m.kind,m.peer,m.timestamp,r.client_sequence AS receipt_client,
       CASE WHEN r.id IS NULL THEN m.event
            ELSE json_set(m.event,'$.message_seq',r.client_sequence) END AS event
FROM messages m LEFT JOIN legacy_private_receipts r ON r.id=m.id;

-- 保留回执来源以应对多次历史补全。只有身份或客户端序号变化、原行删除时才清理。
CREATE TRIGGER IF NOT EXISTS legacy_private_update AFTER UPDATE OF event,peer,kind ON messages WHEN OLD.kind='private' BEGIN
    DELETE FROM legacy_private_receipts WHERE id=OLD.id
      AND (NEW.kind<>'private' OR NEW.peer<>peer OR json_extract(NEW.event,'$.client_sequence') IS NOT client_sequence);
END;
CREATE TRIGGER IF NOT EXISTS legacy_private_delete AFTER DELETE ON messages WHEN OLD.kind='private' BEGIN
    DELETE FROM legacy_private_receipts WHERE id=OLD.id;
END;
CREATE INDEX IF NOT EXISTS legacy_private_sequence ON legacy_private_receipts(peer,client_sequence);
