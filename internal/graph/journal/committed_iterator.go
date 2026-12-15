package journal

import (
	"context"
	"fmt"
	"sort"
)

// ChangeFamily identifies a logical family represented by a committed
// transaction. Phase 1 publishes graph changes; later phases add catalog,
// dependency, derived-data, embedding, security and activation families without
// changing iterator ordering.
type ChangeFamily string

const (
	ChangeFamilyGraph                ChangeFamily = "graph"
	ChangeFamilyCatalog              ChangeFamily = "catalog"
	ChangeFamilyDependency           ChangeFamily = "dependency"
	ChangeFamilyDerived              ChangeFamily = "derived"
	ChangeFamilyEmbeddingSet         ChangeFamily = "embedding_set"
	ChangeFamilySecurityInvalidation ChangeFamily = "security_invalidation"
	ChangeFamilyActivation           ChangeFamily = "activation"
)

// CommittedTransaction is the revision-ordered logical journal view consumed by
// derived systems. GraphEntry is populated by the Phase 1 graph adapter.
type CommittedTransaction struct {
	SpaceID       string
	DomainID      string
	Revision      uint64
	TransactionID string
	Families      []ChangeFamily
	GraphEntry    *Entry
}

// CommittedIterator iterates a stable, revision-ordered snapshot of committed
// logical transactions.
type CommittedIterator struct {
	transactions []CommittedTransaction
	next         int
}

// NewGraphCommittedIterator adapts compact graph entries into the generic
// committed-transaction iterator while rejecting duplicate scope revisions.
func NewGraphCommittedIterator(entries []Entry) (*CommittedIterator, error) {
	transactions := make([]CommittedTransaction, 0, len(entries))
	seen := map[string]struct{}{}
	for _, entry := range entries {
		if entry.Revision == 0 || entry.SpaceID == "" || entry.DomainID == "" {
			return nil, fmt.Errorf("invalid committed graph journal entry")
		}
		key := fmt.Sprintf("%s\x00%s\x00%d", entry.SpaceID, entry.DomainID, entry.Revision)
		if _, ok := seen[key]; ok {
			return nil, fmt.Errorf("duplicate committed graph revision %s", key)
		}
		seen[key] = struct{}{}
		copy := cloneEntry(entry)
		transactions = append(transactions, CommittedTransaction{SpaceID: entry.SpaceID, DomainID: entry.DomainID, Revision: entry.Revision, TransactionID: entry.TransactionID, Families: []ChangeFamily{ChangeFamilyGraph}, GraphEntry: &copy})
	}
	sort.SliceStable(transactions, func(i, j int) bool {
		if transactions[i].SpaceID != transactions[j].SpaceID {
			return transactions[i].SpaceID < transactions[j].SpaceID
		}
		if transactions[i].DomainID != transactions[j].DomainID {
			return transactions[i].DomainID < transactions[j].DomainID
		}
		return transactions[i].Revision < transactions[j].Revision
	})
	return &CommittedIterator{transactions: transactions}, nil
}

// Next returns the next committed transaction and false at the end.
func (i *CommittedIterator) Next(ctx context.Context) (CommittedTransaction, bool, error) {
	if err := ctx.Err(); err != nil {
		return CommittedTransaction{}, false, err
	}
	if i == nil || i.next >= len(i.transactions) {
		return CommittedTransaction{}, false, nil
	}
	transaction := i.transactions[i.next]
	i.next++
	transaction.Families = append([]ChangeFamily(nil), transaction.Families...)
	if transaction.GraphEntry != nil {
		entry := cloneEntry(*transaction.GraphEntry)
		transaction.GraphEntry = &entry
	}
	return transaction, true, nil
}
