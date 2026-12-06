package schema

import (
	"github.com/Wei-Shaw/sub2api/ent/schema/mixins"

	"entgo.io/ent"
	"entgo.io/ent/dialect"
	"entgo.io/ent/dialect/entsql"
	"entgo.io/ent/schema"
	"entgo.io/ent/schema/field"
	"entgo.io/ent/schema/index"
)

var requestAuditUploadJobStatuses = []string{"pending", "packaging", "ready", "uploading", "completed", "paused", "failed"}

// RequestAuditUploadJob tracks one account-specific local archive upload.
type RequestAuditUploadJob struct {
	ent.Schema
}

func (RequestAuditUploadJob) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "request_audit_upload_jobs"}}
}

func (RequestAuditUploadJob) Mixin() []ent.Mixin { return []ent.Mixin{mixins.TimeMixin{}} }

func (RequestAuditUploadJob) Fields() []ent.Field {
	return []ent.Field{
		field.Int64("target_account_id"),
		field.Int64("model_group_id").Optional().Nillable(),
		field.String("local_path").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.Int64("file_size").Default(0),
		field.String("sha256").MaxLen(64).Default(""),
		field.String("remote_path").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.String("baidu_upload_id").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.Enum("status").Values(requestAuditUploadJobStatuses...).Default("pending"),
		field.String("lease_owner").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.Time("lease_expires_at").Optional().Nillable().SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
		field.Int("attempt_count").Default(0),
		field.String("last_error").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.Time("started_at").Optional().Nillable().SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
		field.Time("completed_at").Optional().Nillable().SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
	}
}

func (RequestAuditUploadJob) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("target_account_id", "status", "id"),
		index.Fields("lease_expires_at"),
		index.Fields("sha256"),
		index.Fields("remote_path"),
	}
}
