package graphstorage

import (
	"testing"

	"github.com/google/uuid"
)

func TestSearchProfileCatalogChangeBatchFormatFailsClosed(t *testing.T) {
	valid := SearchProfileCatalogChangeBatch{Version: 1, Operation: "CREATE_SEARCH_PROFILE_VERSION", Revision: 2, ResultKind: "SEARCH_PROFILE_VERSION", ResultID: uuid.NewString()}
	payload, err := EncodeSearchProfileCatalogChangeBatch(valid)
	if err != nil {
		t.Fatalf("EncodeSearchProfileCatalogChangeBatch() error = %v", err)
	}
	if err := validateChangeBatchKind(ChangeBatchKindSearchProfileCatalog, payload); err != nil {
		t.Fatalf("validateChangeBatchKind() error = %v", err)
	}
	invalid := valid
	invalid.Operation = "EXECUTE_SEARCH_PROFILE"
	if _, err := EncodeSearchProfileCatalogChangeBatch(invalid); err == nil {
		t.Fatal("unsupported operation was accepted")
	}
	if err := validateChangeBatchKind(ChangeBatchKindSearchProfileCatalog, []byte(`{"version":1}`)); err == nil {
		t.Fatal("incomplete payload was accepted")
	}
}
