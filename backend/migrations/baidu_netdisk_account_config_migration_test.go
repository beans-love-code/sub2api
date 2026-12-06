package migrations

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBaiduNetdiskAccountConfigMigrationContract(t *testing.T) {
	raw, err := FS.ReadFile("237_baidu_netdisk_account_config.sql")
	require.NoError(t, err)
	sql := strings.ToLower(string(raw))
	for _, fragment := range []string{
		"alter table baidu_netdisk_accounts",
		"add column if not exists app_key text not null default ''",
		"add column if not exists secret_key_ciphertext text",
		"add column if not exists redirect_uri text not null default 'oob'",
		"add column if not exists account_type_mode varchar(16) not null default 'auto'",
		"add column if not exists configured_account_type varchar(32) not null default ''",
		"add column if not exists detected_account_type varchar(32) not null default ''",
		"add column if not exists upload_concurrency integer not null default 4",
		"add column if not exists part_size_bytes bigint not null default 4194304",
		"account_type_mode in ('auto', 'manual')",
		"upload_concurrency between 1 and 30",
		"part_size_bytes in (4194304, 8388608, 16777216)",
	} {
		require.Contains(t, sql, fragment)
	}
}
