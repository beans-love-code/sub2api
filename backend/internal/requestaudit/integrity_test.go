package requestaudit

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateRecordFileChecksIndexIntegrityAndIdentity(t *testing.T) {
	payload := []byte(`{"schema_version":2,"request_id":"req-1"}`)
	digest := sha256.Sum256(payload)
	record, err := ValidateRecordFile(payload, FileIndex{RequestID: "req-1", FileSize: int64(len(payload)), SHA256: hex.EncodeToString(digest[:])})
	require.NoError(t, err)
	require.Equal(t, "req-1", record.RequestID)

	_, err = ValidateRecordFile(append(payload, ' '), FileIndex{RequestID: "req-1", FileSize: int64(len(payload)), SHA256: hex.EncodeToString(digest[:])})
	require.ErrorIs(t, err, ErrRecordIntegrity)
	_, err = ValidateRecordFile(payload, FileIndex{RequestID: "other", FileSize: int64(len(payload)), SHA256: hex.EncodeToString(digest[:])})
	require.ErrorIs(t, err, ErrRecordIntegrity)
}
