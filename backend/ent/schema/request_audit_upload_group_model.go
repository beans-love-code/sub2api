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

// RequestAuditUploadGroupModel stores an exact model membership.
type RequestAuditUploadGroupModel struct {
	ent.Schema
}

func (RequestAuditUploadGroupModel) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "request_audit_upload_group_models"}}
}

func (RequestAuditUploadGroupModel) Mixin() []ent.Mixin { return []ent.Mixin{mixins.TimeMixin{}} }

func (RequestAuditUploadGroupModel) Fields() []ent.Field {
	return []ent.Field{
		field.Int64("group_id"),
		field.String("model_name").SchemaType(map[string]string{dialect.Postgres: "text"}).NotEmpty(),
	}
}

func (RequestAuditUploadGroupModel) Indexes() []ent.Index {
	return []ent.Index{index.Fields("model_name").Unique(), index.Fields("group_id", "model_name").Unique()}
}
