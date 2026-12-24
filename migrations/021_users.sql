-- 从 1000000 起分配，不复用课程中的测试用户（如 7 和 9）。
CREATE TABLE IF NOT EXISTS users (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    email VARCHAR(254) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    password_hash VARBINARY(60) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_users_email (email)
) ENGINE=InnoDB AUTO_INCREMENT=1000000 DEFAULT CHARSET=utf8mb4;

-- 在暂停旧版写入时运行。旧库可能用 dev-token 模拟过更大的 UID。
SET @next_user_id = GREATEST(
    1000000,
    (SELECT COALESCE(MAX(user_id), 0) + 1 FROM article_likes),
    (SELECT COALESCE(MAX(id), 0) + 1 FROM users),
    (SELECT COALESCE(AUTO_INCREMENT, 1000000) FROM information_schema.TABLES
        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'users')
);
SET @sql = CONCAT('ALTER TABLE users AUTO_INCREMENT = ', @next_user_id);
PREPARE bump_user_id FROM @sql;
EXECUTE bump_user_id;
DEALLOCATE PREPARE bump_user_id;
