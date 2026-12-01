package journal

import (
	"context"
	"fmt"
	"testing"
)

func TestGraphCommittedIteratorOrdersScopeRevisions(t *testing.T) {
	iterator, err := NewGraphCommittedIterator([]Entry{
		{Version: journalVersion, SpaceID: "space-b", DomainID: "domain-a", Revision: 1},
		{Version: journalVersion, SpaceID: "space-a", DomainID: "domain-a", Revision: 2},
		{Version: journalVersion, SpaceID: "space-a", DomainID: "domain-a", Revision: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for {
		transaction, ok, err := iterator.Next(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		got = append(got, fmt.Sprintf("%s:%s:%d", transaction.SpaceID, transaction.DomainID, transaction.Revision))
	}
	want := []string{"space-a:domain-a:1", "space-a:domain-a:2", "space-b:domain-a:1"}
	if len(got) != len(want) {
		t.Fatalf("got %v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v want %v", got, want)
		}
	}
}

func TestGraphCommittedIteratorRejectsDuplicateRevision(t *testing.T) {
	_, err := NewGraphCommittedIterator([]Entry{{Version: journalVersion, SpaceID: "space", DomainID: "domain", Revision: 1}, {Version: journalVersion, SpaceID: "space", DomainID: "domain", Revision: 1}})
	if err == nil {
		t.Fatal("expected duplicate revision error")
	}
}
