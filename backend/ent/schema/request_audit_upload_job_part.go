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

var requestAuditUploadJobPartStatuses = []string{"pending", "uploading", "uploaded", "failed"}

// RequestAuditUploadJobPart stores idempotent per-part upload progress.
type RequestAuditUploadJobPart struct {
	ent.Schema
}

func (RequestAuditUploadJobPart) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "request_audit_upload_job_parts"}}
}

func (RequestAuditUploadJobPart) Mixin() []ent.Mixin { return []ent.Mixin{mixins.TimeMixin{}} }

func (RequestAuditUploadJobPart) Fields() []ent.Field {
	return []ent.Field{
		field.Int64("job_id"),
		field.Int("part_no"),
		field.String("part_sha256").MaxLen(64).Default(""),
		field.Int64("part_size").Default(0),
		field.Enum("status").Values(requestAuditUploadJobPartStatuses...).Default("pending"),
		field.String("remote_block_id").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.Int("attempt_count").Default(0),
	}
}

func (RequestAuditUploadJobPart) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("job_id", "part_no").Unique(),
		index.Fields("job_id", "status"),
	}
}
