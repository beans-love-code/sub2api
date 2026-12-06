package schema

import (
	"time"

	"entgo.io/ent"
	"entgo.io/ent/dialect"
	"entgo.io/ent/dialect/entsql"
	"entgo.io/ent/schema"
	"entgo.io/ent/schema/edge"
	"entgo.io/ent/schema/field"
	"entgo.io/ent/schema/index"
)

// GroupAutoTransferBinding links one standby inventory group to its use group.
type GroupAutoTransferBinding struct {
	ent.Schema
}

func (GroupAutoTransferBinding) Annotations() []schema.Annotation {
	return []schema.Annotation{
		entsql.Annotation{
			Table: "group_auto_transfer_bindings",
			Checks: map[string]string{
				"chk_group_auto_transfer_distinct_groups": "use_group_id <> standby_group_id",
			},
		},
	}
}

func (GroupAutoTransferBinding) Fields() []ent.Field {
	return []ent.Field{
		field.Int64("use_group_id"),
		field.Int64("standby_group_id"),
		field.Bool("enabled").Default(true),
		field.Time("created_at").
			Default(time.Now).
			Immutable().
			SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
		field.Time("updated_at").
			Default(time.Now).
			UpdateDefault(time.Now).
			SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
	}
}

func (GroupAutoTransferBinding) Edges() []ent.Edge {
	return []ent.Edge{
		edge.From("use_group", Group.Type).
			Ref("auto_transfer_bindings").
			Field("use_group_id").
			Unique().
			Required().
			Annotations(entsql.OnDelete(entsql.Restrict)),
		edge.From("standby_group", Group.Type).
			Ref("standby_auto_transfer_binding").
			Field("standby_group_id").
			Unique().
			Required().
			Annotations(entsql.OnDelete(entsql.Restrict)),
	}
}

func (GroupAutoTransferBinding) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("use_group_id", "standby_group_id").
			Unique().
			StorageKey("uq_group_auto_transfer_pair"),
		index.Fields("standby_group_id").
			Unique().
			StorageKey("uq_group_auto_transfer_standby"),
		index.Fields("use_group_id", "enabled").
			StorageKey("idx_group_auto_transfer_use_group"),
	}
}
