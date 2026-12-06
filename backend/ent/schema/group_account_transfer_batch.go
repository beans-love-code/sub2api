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

// GroupAccountTransferBatch records one completed atomic inventory transfer.
type GroupAccountTransferBatch struct {
	ent.Schema
}

func (GroupAccountTransferBatch) Annotations() []schema.Annotation {
	return []schema.Annotation{
		entsql.Annotation{
			Table: "group_account_transfer_batches",
			Checks: map[string]string{
				"chk_group_transfer_batch_account_count": "account_count >= 0",
				"chk_group_transfer_batch_lifecycle_status": "lifecycle_status IN ('active', 'ended', 'superseded')",
			},
		},
	}
}

func (GroupAccountTransferBatch) Fields() []ent.Field {
	return []ent.Field{
		field.Int64("source_group_id"),
		field.Int64("target_group_id"),
		field.String("trigger_request_id").
			MaxLen(64).
			Optional().
			Nillable(),
		field.String("trigger_reason").
			MaxLen(64).
			NotEmpty(),
		field.Int("account_count").
			NonNegative(),
		field.Time("started_at").
			Default(time.Now).
			Immutable().
			SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
		field.Time("ended_at").
			Optional().
			Nillable().
			SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
		field.String("lifecycle_status").
			MaxLen(16).
			Default("active"),
		field.String("end_reason").
			MaxLen(64).
			Optional().
			Nillable(),
		field.Time("created_at").
			Default(time.Now).
			Immutable().
			SchemaType(map[string]string{dialect.Postgres: "timestamptz"}),
	}
}

func (GroupAccountTransferBatch) Edges() []ent.Edge {
	return []ent.Edge{
		edge.From("source_group", Group.Type).
			Ref("source_transfer_batches").
			Field("source_group_id").
			Unique().
			Required().
			Annotations(entsql.OnDelete(entsql.Restrict)),
		edge.From("target_group", Group.Type).
			Ref("target_transfer_batches").
			Field("target_group_id").
			Unique().
			Required().
			Annotations(entsql.OnDelete(entsql.Restrict)),
		edge.To("accounts", Account.Type).
			Through("items", GroupAccountTransferItem.Type),
	}
}

func (GroupAccountTransferBatch) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("target_group_id", "created_at").
			StorageKey("idx_group_transfer_target_created"),
		index.Fields("source_group_id", "created_at").
			StorageKey("idx_group_transfer_source_created"),
		index.Fields("target_group_id", "lifecycle_status", "started_at").
			StorageKey("idx_group_transfer_target_lifecycle_started"),
		index.Fields("source_group_id", "lifecycle_status", "started_at").
			StorageKey("idx_group_transfer_source_lifecycle_started"),
		index.Fields("target_group_id").
			Unique().
			StorageKey("uq_group_transfer_target_active").
			Annotations(entsql.IndexWhere("lifecycle_status = 'active'")),
	}
}
