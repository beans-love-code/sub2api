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

// BaiduNetdiskAuthSession stores a hashed, one-shot OOB authorization state.
type BaiduNetdiskAuthSession struct {
	ent.Schema
}

func (BaiduNetdiskAuthSession) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "baidu_netdisk_auth_sessions"}}
}

func (BaiduNetdiskAuthSession) Mixin() []ent.Mixin { return []ent.Mixin{mixins.TimeMixin{}} }

func (BaiduNetdiskAuthSession) Fields() []ent.Field {
	return []ent.Field{
		field.String("state_hash").MaxLen(128).NotEmpty(),
		field.Int64("admin_user_id"),
		field.Int64("account_id").Optional().Nillable(),
		field.Time("expires_at").SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
		field.Time("consumed_at").Optional().Nillable().SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
	}
}

func (BaiduNetdiskAuthSession) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("state_hash").Unique(),
		index.Fields("admin_user_id", "expires_at"),
		index.Fields("account_id"),
		index.Fields("expires_at"),
	}
}
