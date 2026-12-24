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
