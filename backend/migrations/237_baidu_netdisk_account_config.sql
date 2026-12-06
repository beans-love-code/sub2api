-- Move Baidu Netdisk OAuth and per-account upload limits into the database.
SET LOCAL lock_timeout = '5s';

ALTER TABLE baidu_netdisk_accounts
    ADD COLUMN IF NOT EXISTS app_key TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS secret_key_ciphertext TEXT,
    ADD COLUMN IF NOT EXISTS redirect_uri TEXT NOT NULL DEFAULT 'oob',
    ADD COLUMN IF NOT EXISTS account_type_mode VARCHAR(16) NOT NULL DEFAULT 'auto',
    ADD COLUMN IF NOT EXISTS configured_account_type VARCHAR(32) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS detected_account_type VARCHAR(32) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS upload_concurrency INTEGER NOT NULL DEFAULT 4,
    ADD COLUMN IF NOT EXISTS part_size_bytes BIGINT NOT NULL DEFAULT 4194304;

ALTER TABLE baidu_netdisk_accounts
    DROP CONSTRAINT IF EXISTS baidu_netdisk_accounts_account_type_mode_check,
    DROP CONSTRAINT IF EXISTS baidu_netdisk_accounts_upload_concurrency_check,
    DROP CONSTRAINT IF EXISTS baidu_netdisk_accounts_part_size_check;

ALTER TABLE baidu_netdisk_accounts
    ADD CONSTRAINT baidu_netdisk_accounts_account_type_mode_check
        CHECK (account_type_mode IN ('auto', 'manual')),
    ADD CONSTRAINT baidu_netdisk_accounts_upload_concurrency_check
        CHECK (upload_concurrency BETWEEN 1 AND 30),
    ADD CONSTRAINT baidu_netdisk_accounts_part_size_check
        CHECK (part_size_bytes IN (4194304, 8388608, 16777216));
