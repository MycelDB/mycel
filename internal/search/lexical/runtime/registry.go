package runtime

import (
	"context"
	"fmt"
	"strings"
	"sync"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	lexicalacquisition "github.com/myceldb/mycel/internal/search/lexical/acquisition"
	lexicalexecution "github.com/myceldb/mycel/internal/search/lexical/execution"
	lexicalreadview "github.com/myceldb/mycel/internal/search/lexical/readview"
)

type Registration struct {
	SpaceID          string
	DomainID         string
	IndexID          indexmodel.IndexID
	IndexVersionID   indexmodel.IndexVersionID
	DefaultForDomain bool
	Acquirer         *lexicalacquisition.Acquirer
	AnalyzerResolver lexicalexecution.AnalyzerResolver
	AnalyzerBindings []lexicalreadview.AnalyzerBinding
}

type Registry struct {
	mu       sync.RWMutex
	versions map[string]Registration
	defaults map[string]string
}

func NewRegistry() *Registry {
	return &Registry{versions: make(map[string]Registration), defaults: make(map[string]string)}
}

func (r *Registry) Register(value Registration) error {
	if r == nil || strings.TrimSpace(value.SpaceID) == "" || strings.TrimSpace(value.DomainID) == "" || value.IndexID == "" || value.IndexVersionID == "" || value.Acquirer == nil || value.AnalyzerResolver == nil || len(value.AnalyzerBindings) == 0 {
		return ErrUnavailable
	}
	key := registryVersionKey(value.SpaceID, value.DomainID, value.IndexVersionID)
	domainKey := registryDomainKey(value.SpaceID, value.DomainID)
	value.SpaceID = strings.TrimSpace(value.SpaceID)
	value.DomainID = strings.TrimSpace(value.DomainID)
	value.AnalyzerBindings = append([]lexicalreadview.AnalyzerBinding(nil), value.AnalyzerBindings...)
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.versions[key]; exists {
		return fmt.Errorf("%w: lexical index version is already registered", ErrUnavailable)
	}
	if value.DefaultForDomain {
		if _, exists := r.defaults[domainKey]; exists {
			return fmt.Errorf("%w: default lexical index is already registered", ErrUnavailable)
		}
		r.defaults[domainKey] = key
	}
	r.versions[key] = value
	return nil
}

func (r *Registry) Unregister(spaceID, domainID string, versionID indexmodel.IndexVersionID) {
	if r == nil {
		return
	}
	key := registryVersionKey(spaceID, domainID, versionID)
	domainKey := registryDomainKey(spaceID, domainID)
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.versions, key)
	if r.defaults[domainKey] == key {
		delete(r.defaults, domainKey)
	}
}

func (r *Registry) Resolve(ctx context.Context, request retrievalservice.LexicalExecuteRequest) (Resolved, error) {
	if err := ctx.Err(); err != nil {
		return Resolved{}, err
	}
	value, err := r.registration(request)
	if err != nil {
		return Resolved{}, err
	}
	return Resolved{IndexID: value.IndexID, IndexVersionID: value.IndexVersionID, Acquirer: value.Acquirer, AnalyzerResolver: value.AnalyzerResolver}, nil
}

func (r *Registry) Describe(ctx context.Context, request retrievalservice.LexicalExecuteRequest) (Description, error) {
	if err := ctx.Err(); err != nil {
		return Description{}, err
	}
	value, err := r.registration(request)
	if err != nil {
		return Description{}, err
	}
	return Description{IndexID: value.IndexID, IndexVersionID: value.IndexVersionID, AnalyzerBindings: append([]lexicalreadview.AnalyzerBinding(nil), value.AnalyzerBindings...)}, nil
}

func (r *Registry) registration(request retrievalservice.LexicalExecuteRequest) (Registration, error) {
	if r == nil {
		return Registration{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "resolve lexical index", "lexical runtime registry is unavailable", ErrUnavailable)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	var value Registration
	var ok bool
	if request.IndexVersionID != "" {
		value, ok = r.versions[registryVersionKey(request.Scope.SpaceID, request.Scope.DomainID, request.IndexVersionID)]
	} else if key := r.defaults[registryDomainKey(request.Scope.SpaceID, request.Scope.DomainID)]; key != "" {
		value, ok = r.versions[key]
	}
	if !ok || request.IndexID != "" && request.IndexID != value.IndexID {
		return Registration{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "resolve lexical index", "qualified lexical index version is not registered on this replica", ErrUnavailable)
	}
	return value, nil
}

func registryVersionKey(spaceID, domainID string, versionID indexmodel.IndexVersionID) string {
	return strings.TrimSpace(spaceID) + "\x00" + strings.TrimSpace(domainID) + "\x00" + strings.TrimSpace(string(versionID))
}

func registryDomainKey(spaceID, domainID string) string {
	return strings.TrimSpace(spaceID) + "\x00" + strings.TrimSpace(domainID)
}

var _ Provider = (*Registry)(nil)
