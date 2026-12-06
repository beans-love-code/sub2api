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

// GroupAutoTransferPolicy stores lifecycle and standby selection settings for a use group.
type GroupAutoTransferPolicy struct {
	ent.Schema
}

func (GroupAutoTransferPolicy) Annotations() []schema.Annotation {
	return []schema.Annotation{
		entsql.Annotation{
			Table: "group_auto_transfer_policies",
			Checks: map[string]string{
				"chk_group_auto_transfer_policy_tie_window": "tie_window_seconds >= 0",
			},
		},
	}
}

func (GroupAutoTransferPolicy) Fields() []ent.Field {
	return []ent.Field{
		field.Int64("use_group_id"),
		field.Int64("archive_group_id").
			Optional().
			Nillable(),
		field.JSON("end_conditions", []string{}).
			Default([]string{}).
			SchemaType(map[string]string{dialect.Postgres: "jsonb"}),
		field.Int("tie_window_seconds").
			NonNegative().
			Default(86400),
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

func (GroupAutoTransferPolicy) Edges() []ent.Edge {
	return []ent.Edge{
		edge.From("use_group", Group.Type).
			Ref("auto_transfer_policy").
			Field("use_group_id").
			Unique().
			Required().
			Annotations(entsql.OnDelete(entsql.Restrict)),
		edge.From("archive_group", Group.Type).
			Ref("auto_transfer_archive_policies").
			Field("archive_group_id").
			Unique().
			Annotations(entsql.OnDelete(entsql.Restrict)),
	}
}

func (GroupAutoTransferPolicy) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("use_group_id").
			Unique().
			StorageKey("uq_group_auto_transfer_policy_use_group"),
		index.Fields("archive_group_id").
			StorageKey("idx_group_auto_transfer_policy_archive_group"),
	}
}
