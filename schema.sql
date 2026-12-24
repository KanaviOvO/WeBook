CREATE TABLE published_articles (
    id BIGINT PRIMARY KEY,
    title VARCHAR(200) NOT NULL,
    content TEXT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO published_articles (id, title, content)
VALUES (42, '第一篇 WeBook 文章', '先让 HTTP 路由跑起来。');

INSERT INTO published_articles (id, title, content)
VALUES (44, '还没有人点赞的文章', '用来验证零点赞。');

CREATE TABLE article_likes (
    article_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    PRIMARY KEY (article_id, user_id),
    CONSTRAINT fk_article_likes_article FOREIGN KEY (article_id) REFERENCES published_articles (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO article_likes (article_id, user_id)
VALUES (42, 7), (42, 9);


CREATE TABLE article_like_counts (
    article_id BIGINT PRIMARY KEY,
    like_count BIGINT NOT NULL,
    CONSTRAINT ck_article_like_count_nonnegative CHECK (like_count >= 0),
    CONSTRAINT fk_article_like_counts_article FOREIGN KEY (article_id) REFERENCES published_articles (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 初始化时给每篇已发布文章创建计数行，包括没有赞的文章。
INSERT INTO article_like_counts (article_id, like_count)
SELECT a.id, COUNT(l.user_id)
FROM published_articles a
LEFT JOIN article_likes l ON l.article_id = a.id
GROUP BY a.id;

CREATE TABLE article_read_counts (
    article_id BIGINT PRIMARY KEY,
    read_count BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT fk_article_read_counts_article FOREIGN KEY (article_id) REFERENCES published_articles (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO article_read_counts (article_id)
SELECT id FROM published_articles;

CREATE TABLE processed_read_events (
    event_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY
) ENGINE=InnoDB;

-- 从 1000000 起分配，不复用课程中的测试用户（如 7 和 9）。
CREATE TABLE IF NOT EXISTS users (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    email VARCHAR(254) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    password_hash VARBINARY(60) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_users_email (email)
) ENGINE=InnoDB AUTO_INCREMENT=1000000 DEFAULT CHARSET=utf8mb4;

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

CREATE TABLE IF NOT EXISTS article_comments (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    article_id BIGINT NOT NULL,
    uid BIGINT NOT NULL,
    content VARCHAR(500) NOT NULL,
    reply_to BIGINT NULL,
    created_ms BIGINT NOT NULL,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    KEY idx_comments_page (article_id, deleted, id),
    CONSTRAINT fk_comments_article FOREIGN KEY (article_id) REFERENCES published_articles(id),
    CONSTRAINT fk_comments_user FOREIGN KEY (uid) REFERENCES users(id),
    CONSTRAINT fk_comments_parent FOREIGN KEY (reply_to) REFERENCES article_comments(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- A key belongs to one user, even across articles. The comment is the
-- source of truth: no secondary copy of text survives a soft deletion.
CREATE TABLE IF NOT EXISTS comment_requests (
    uid BIGINT NOT NULL,
    request_key VARBINARY(80) NOT NULL,
    comment_id BIGINT NULL,
    PRIMARY KEY (uid, request_key),
    CONSTRAINT fk_comment_requests_comment FOREIGN KEY (comment_id) REFERENCES article_comments(id)
) ENGINE=InnoDB;
