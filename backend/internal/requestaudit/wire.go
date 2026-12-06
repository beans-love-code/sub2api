package requestaudit

import "github.com/google/wire"

var ProviderSet = wire.NewSet(NewManager, ProvideIndexWriter)

func ProvideIndexWriter(repository Repository) IndexWriter { return repository }
