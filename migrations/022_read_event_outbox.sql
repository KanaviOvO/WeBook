-- 对已存在的第 21 节库只需执行本文件。由 Article 写入，后台发送成功后删除。
CREATE TABLE IF NOT EXISTS read_event_outbox (
    event_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    article_id BIGINT NOT NULL,
    uid BIGINT NOT NULL,
    attempts BIGINT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    KEY idx_outbox_due (next_attempt_at, event_id)
) ENGINE=InnoDB;
