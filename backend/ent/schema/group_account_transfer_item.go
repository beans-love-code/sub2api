package schema

import (
	"entgo.io/ent"
	"entgo.io/ent/dialect/entsql"
	"entgo.io/ent/schema"
	"entgo.io/ent/schema/edge"
	"entgo.io/ent/schema/field"
)

// GroupAccountTransferItem stores per-account priority snapshots for a batch.
type GroupAccountTransferItem struct {
	ent.Schema
}

func (GroupAccountTransferItem) Annotations() []schema.Annotation {
	return []schema.Annotation{
		entsql.Annotation{Table: "group_account_transfer_items"},
		field.ID("batch_id", "account_id"),
	}
}

func (GroupAccountTransferItem) Fields() []ent.Field {
	return []ent.Field{
		field.Int64("batch_id"),
		field.Int64("account_id"),
		field.Int("source_priority"),
		field.Int("target_priority"),
	}
}

func (GroupAccountTransferItem) Edges() []ent.Edge {
	return []ent.Edge{
		edge.To("batch", GroupAccountTransferBatch.Type).
			Field("batch_id").
			Unique().
			Required().
			StorageKey(edge.Symbol("fk_group_transfer_item_batch")).
			Annotations(entsql.OnDelete(entsql.Cascade)),
		edge.To("account", Account.Type).
			Field("account_id").
			Unique().
			Required().
			StorageKey(edge.Symbol("fk_group_transfer_item_account")).
			Annotations(entsql.OnDelete(entsql.Restrict)),
	}
}
