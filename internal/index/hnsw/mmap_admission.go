package hnsw

import "sync"

const MaximumMappedVectorSearchBytes = uint64(512 << 20)

type mappedVectorAdmission struct {
	mu   sync.Mutex
	used uint64
}

var vectorSearchMappingAdmission mappedVectorAdmission

func (admission *mappedVectorAdmission) tryAcquire(requested uint64) (func(), bool) {
	if requested == 0 || requested > MaximumMappedVectorSearchBytes {
		return func() {}, false
	}
	admission.mu.Lock()
	if admission.used > MaximumMappedVectorSearchBytes-requested {
		admission.mu.Unlock()
		return func() {}, false
	}
	admission.used += requested
	admission.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			admission.mu.Lock()
			admission.used -= requested
			admission.mu.Unlock()
		})
	}, true
}
