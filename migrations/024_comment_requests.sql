-- A key belongs to one user, even across articles. The comment is the
-- source of truth: no secondary copy of text survives a soft deletion.
CREATE TABLE IF NOT EXISTS comment_requests (
    uid BIGINT NOT NULL,
    request_key VARBINARY(80) NOT NULL,
    comment_id BIGINT NULL,
    PRIMARY KEY (uid, request_key),
    CONSTRAINT fk_comment_requests_comment FOREIGN KEY (comment_id) REFERENCES article_comments(id)
) ENGINE=InnoDB;
