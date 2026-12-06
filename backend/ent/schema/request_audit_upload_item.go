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

var requestAuditUploadItemStatuses = []string{"pending", "packaged", "uploaded", "paused", "failed", "skipped_unmatched"}

// RequestAuditUploadItem is the unique assignment ledger row for one audit file.
type RequestAuditUploadItem struct {
	ent.Schema
}

func (RequestAuditUploadItem) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "request_audit_upload_items"}}
}

func (RequestAuditUploadItem) Mixin() []ent.Mixin { return []ent.Mixin{mixins.TimeMixin{}} }

func (RequestAuditUploadItem) Fields() []ent.Field {
	return []ent.Field{
		field.Int64("audit_file_id"),
		field.String("model_name").SchemaType(map[string]string{dialect.Postgres: "text"}).NotEmpty(),
		field.Int64("model_group_id").Optional().Nillable(),
		field.Int64("target_account_id").Optional().Nillable(),
		field.String("remote_dir").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.Enum("status").Values(requestAuditUploadItemStatuses...).Default("pending"),
		field.Int64("job_id").Optional().Nillable(),
		field.Int("attempt_count").Default(0),
		field.String("last_error").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.Time("uploaded_at").Optional().Nillable().SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
	}
}

func (RequestAuditUploadItem) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("audit_file_id").Unique(),
		index.Fields("target_account_id", "status", "id"),
		index.Fields("job_id").Unique(),
	}
}
