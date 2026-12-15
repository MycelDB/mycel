package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
)

type WorkClass string

const (
	WorkIndexBuild                 WorkClass = "INDEX_BUILD"
	WorkIndexCatchUp               WorkClass = "INDEX_CATCH_UP"
	WorkIndexValidation            WorkClass = "INDEX_VALIDATION"
	WorkIndexRebuild               WorkClass = "INDEX_REBUILD"
	WorkIndexMerge                 WorkClass = "INDEX_MERGE"
	WorkAuthoritativeVectorCompact WorkClass = "AUTHORITATIVE_VECTOR_COMPACTION"
)

var (
	ErrInvalidRequest = errors.New("maintenance scheduler: invalid request")
	ErrLimitExceeded  = errors.New("maintenance scheduler: request exceeds configured limit")
)

type Config struct {
	MaximumConcurrent  int
	MaximumPerDomain   int
	MaximumCPUUnits    uint64
	MaximumMemoryBytes uint64
	MaximumIOBytes     uint64
}

type Request struct {
	Class       WorkClass
	SpaceID     string
	DomainID    string
	CPUUnits    uint64
	MemoryBytes uint64
	IOBytes     uint64
}

type Usage struct {
	Concurrent  int
	CPUUnits    uint64
	MemoryBytes uint64
	IOBytes     uint64
	ByDomain    map[string]int
	ByClass     map[WorkClass]int
}

type Scheduler struct {
	mu      sync.Mutex
	config  Config
	usage   Usage
	changed chan struct{}
}

func New(config Config) (*Scheduler, error) {
	if config.MaximumConcurrent <= 0 || config.MaximumPerDomain <= 0 || config.MaximumPerDomain > config.MaximumConcurrent || config.MaximumCPUUnits == 0 || config.MaximumMemoryBytes == 0 || config.MaximumIOBytes == 0 {
		return nil, fmt.Errorf("%w: every scheduler ceiling must be positive and per-domain concurrency cannot exceed global concurrency", ErrInvalidRequest)
	}
	return &Scheduler{config: config, usage: Usage{ByDomain: map[string]int{}, ByClass: map[WorkClass]int{}}, changed: make(chan struct{})}, nil
}

type Permit struct {
	once      sync.Once
	scheduler *Scheduler
	request   Request
}

func (s *Scheduler) Acquire(ctx context.Context, request Request) (*Permit, error) {
	request.SpaceID = strings.TrimSpace(request.SpaceID)
	request.DomainID = strings.TrimSpace(request.DomainID)
	if err := validateRequest(request); err != nil {
		return nil, err
	}
	if request.CPUUnits > s.config.MaximumCPUUnits || request.MemoryBytes > s.config.MaximumMemoryBytes || request.IOBytes > s.config.MaximumIOBytes {
		return nil, ErrLimitExceeded
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		if s.canAcquireLocked(request) {
			s.reserveLocked(request)
			s.mu.Unlock()
			return &Permit{scheduler: s, request: request}, nil
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

func (p *Permit) Release() {
	if p == nil || p.scheduler == nil {
		return
	}
	p.once.Do(func() { p.scheduler.release(p.request) })
}

func (s *Scheduler) Snapshot() Usage {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.usage
	out.ByDomain = make(map[string]int, len(s.usage.ByDomain))
	for key, value := range s.usage.ByDomain {
		out.ByDomain[key] = value
	}
	out.ByClass = make(map[WorkClass]int, len(s.usage.ByClass))
	for key, value := range s.usage.ByClass {
		out.ByClass[key] = value
	}
	return out
}

func (s *Scheduler) canAcquireLocked(request Request) bool {
	domain := domainKey(request)
	return s.usage.Concurrent < s.config.MaximumConcurrent &&
		s.usage.ByDomain[domain] < s.config.MaximumPerDomain &&
		s.usage.CPUUnits+request.CPUUnits <= s.config.MaximumCPUUnits &&
		s.usage.MemoryBytes+request.MemoryBytes <= s.config.MaximumMemoryBytes &&
		s.usage.IOBytes+request.IOBytes <= s.config.MaximumIOBytes
}

func (s *Scheduler) reserveLocked(request Request) {
	domain := domainKey(request)
	s.usage.Concurrent++
	s.usage.CPUUnits += request.CPUUnits
	s.usage.MemoryBytes += request.MemoryBytes
	s.usage.IOBytes += request.IOBytes
	s.usage.ByDomain[domain]++
	s.usage.ByClass[request.Class]++
}

func (s *Scheduler) release(request Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	domain := domainKey(request)
	if s.usage.Concurrent > 0 {
		s.usage.Concurrent--
	}
	s.usage.CPUUnits -= request.CPUUnits
	s.usage.MemoryBytes -= request.MemoryBytes
	s.usage.IOBytes -= request.IOBytes
	if s.usage.ByDomain[domain] <= 1 {
		delete(s.usage.ByDomain, domain)
	} else {
		s.usage.ByDomain[domain]--
	}
	if s.usage.ByClass[request.Class] <= 1 {
		delete(s.usage.ByClass, request.Class)
	} else {
		s.usage.ByClass[request.Class]--
	}
	close(s.changed)
	s.changed = make(chan struct{})
}

func validateRequest(request Request) error {
	if !validClass(request.Class) || request.SpaceID == "" || request.DomainID == "" || request.CPUUnits == 0 || request.MemoryBytes == 0 || request.IOBytes == 0 {
		return ErrInvalidRequest
	}
	return nil
}

func validClass(class WorkClass) bool {
	switch class {
	case WorkIndexBuild, WorkIndexCatchUp, WorkIndexValidation, WorkIndexRebuild, WorkIndexMerge, WorkAuthoritativeVectorCompact:
		return true
	default:
		return false
	}
}

func domainKey(request Request) string { return request.SpaceID + "\x00" + request.DomainID }
