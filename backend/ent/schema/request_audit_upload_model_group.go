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

// RequestAuditUploadModelGroup maps exact model names to one target account.
type RequestAuditUploadModelGroup struct {
	ent.Schema
}

func (RequestAuditUploadModelGroup) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "request_audit_upload_model_groups"}}
}

func (RequestAuditUploadModelGroup) Mixin() []ent.Mixin { return []ent.Mixin{mixins.TimeMixin{}} }

func (RequestAuditUploadModelGroup) Fields() []ent.Field {
	return []ent.Field{
		field.String("name").MaxLen(255).NotEmpty(),
		field.Bool("enabled").Default(true),
		field.Int64("target_account_id"),
		field.String("remote_dir").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
	}
}

func (RequestAuditUploadModelGroup) Indexes() []ent.Index {
	return []ent.Index{index.Fields("name").Unique(), index.Fields("target_account_id", "enabled")}
}
