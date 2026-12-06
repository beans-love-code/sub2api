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

var baiduNetdiskAuthStatuses = []string{"unauthorized", "authorized", "reauth_required", "error"}

// BaiduNetdiskAccount stores one operator-managed Baidu Netdisk identity.
// OAuth token fields are ciphertext and are never intended for list DTOs.
type BaiduNetdiskAccount struct {
	ent.Schema
}

func (BaiduNetdiskAccount) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "baidu_netdisk_accounts"}}
}

func (BaiduNetdiskAccount) Mixin() []ent.Mixin { return []ent.Mixin{mixins.TimeMixin{}} }

func (BaiduNetdiskAccount) Fields() []ent.Field {
	return []ent.Field{
		field.String("name").MaxLen(255).Default(""),
		field.String("baidu_uid").MaxLen(255).NotEmpty(),
		field.String("display_name").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.Bool("enabled").Default(false),
		field.Enum("auth_status").Values(baiduNetdiskAuthStatuses...).Default("unauthorized"),
		field.String("access_token_ciphertext").Optional().Nillable().SchemaType(map[string]string{dialect.Postgres: "text"}),
		field.String("refresh_token_ciphertext").Optional().Nillable().SchemaType(map[string]string{dialect.Postgres: "text"}),
		field.Time("token_expires_at").Optional().Nillable().SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
		field.Int64("token_version").Default(0),
		field.String("scope").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.String("remote_root").SchemaType(map[string]string{dialect.Postgres: "text"}).Default("/apps/sub2api"),
		field.String("app_key").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.String("secret_key_ciphertext").Optional().Nillable().SchemaType(map[string]string{dialect.Postgres: "text"}),
		field.String("redirect_uri").SchemaType(map[string]string{dialect.Postgres: "text"}).Default("oob"),
		field.String("account_type_mode").MaxLen(16).Default("auto"),
		field.String("configured_account_type").MaxLen(32).Default(""),
		field.String("detected_account_type").MaxLen(32).Default(""),
		field.Int("upload_concurrency").Default(4).Range(1, 30),
		field.Int64("part_size_bytes").Default(4 << 20),
		field.Int64("quota_total").Default(0),
		field.Int64("quota_used").Default(0),
		field.Time("last_verified_at").Optional().Nillable().SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
		field.String("last_error").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.String("lease_owner").SchemaType(map[string]string{dialect.Postgres: "text"}).Default(""),
		field.Time("lease_expires_at").Optional().Nillable().SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
		field.Int64("version").Default(0),
		field.Time("disabled_at").Optional().Nillable().SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
	}
}

func (BaiduNetdiskAccount) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("baidu_uid").Unique(),
		index.Fields("enabled", "auth_status"),
		index.Fields("lease_expires_at"),
	}
}
