package repository

import (
	"context"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestSaveBaiduAuthorizationRequiresManualReenable(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	adapter := &baiduAccountServiceAdapter{repo: NewBaiduNetdiskRepository(db)}
	expires := time.Now().Add(time.Hour)

	query := regexp.QuoteMeta(`UPDATE baidu_netdisk_accounts SET baidu_uid=$1,access_token_ciphertext=$2,refresh_token_ciphertext=$3,token_expires_at=$4,token_version=token_version+1,auth_status='authorized',enabled=FALSE,disabled_at=NOW(),last_error='',quota_total=$5,quota_used=$6,last_verified_at=NOW(),updated_at=NOW() WHERE id=$7`)
	mock.ExpectExec(query).
		WithArgs("uid-7", "access-cipher", "refresh-cipher", expires, int64(100), int64(20), int64(7)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	err = adapter.SaveAuthorization(context.Background(), 7, "uid-7", "access-cipher", "refresh-cipher", expires, 100, 20)

	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}
