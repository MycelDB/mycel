package model

import (
	"errors"
	"sort"
	"strings"
)

type CandidateID string

type CandidateIterator interface {
	Next() (CandidateID, bool)
}

type CandidateSet interface {
	Binding() CandidateBinding
	Count() (uint64, bool)
	Contains(CandidateID) bool
	Iterator() CandidateIterator
}

type SortedCandidateSet struct {
	binding CandidateBinding
	ids     []CandidateID
}

func NewCandidateSet(binding CandidateBinding, values []CandidateID) (*SortedCandidateSet, error) {
	if err := binding.Validate(); err != nil {
		return nil, err
	}
	ids := make([]CandidateID, 0, len(values))
	for _, value := range values {
		value = CandidateID(strings.TrimSpace(string(value)))
		if value == "" {
			return nil, errors.New("candidate identity is required")
		}
		ids = append(ids, value)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := ids[:0]
	for _, value := range ids {
		if len(out) == 0 || out[len(out)-1] != value {
			out = append(out, value)
		}
	}
	return &SortedCandidateSet{binding: binding, ids: out}, nil
}

func (s *SortedCandidateSet) Binding() CandidateBinding { return s.binding }

func (s *SortedCandidateSet) Count() (uint64, bool) {
	if s == nil {
		return 0, true
	}
	return uint64(len(s.ids)), true
}

func (s *SortedCandidateSet) Contains(id CandidateID) bool {
	if s == nil {
		return false
	}
	index := sort.Search(len(s.ids), func(index int) bool { return s.ids[index] >= id })
	return index < len(s.ids) && s.ids[index] == id
}

func (s *SortedCandidateSet) Iterator() CandidateIterator {
	if s == nil {
		return &sliceCandidateIterator{}
	}
	return &sliceCandidateIterator{ids: s.ids}
}

func (s *SortedCandidateSet) IDs() []CandidateID {
	if s == nil {
		return nil
	}
	return append([]CandidateID(nil), s.ids...)
}

type sliceCandidateIterator struct {
	ids   []CandidateID
	index int
}

func (i *sliceCandidateIterator) Next() (CandidateID, bool) {
	if i == nil || i.index >= len(i.ids) {
		return "", false
	}
	value := i.ids[i.index]
	i.index++
	return value, true
}

func CandidateIntersect(left, right CandidateSet) (*SortedCandidateSet, error) {
	binding, err := compatibleCandidateBindings(left, right)
	if err != nil {
		return nil, err
	}
	values := make([]CandidateID, 0)
	iterator := left.Iterator()
	for value, ok := iterator.Next(); ok; value, ok = iterator.Next() {
		if right.Contains(value) {
			values = append(values, value)
		}
	}
	return NewCandidateSet(binding, values)
}

func CandidateUnion(left, right CandidateSet) (*SortedCandidateSet, error) {
	binding, err := compatibleCandidateBindings(left, right)
	if err != nil {
		return nil, err
	}
	leftCount, _ := left.Count()
	rightCount, _ := right.Count()
	values := make([]CandidateID, 0, int(leftCount+rightCount))
	for _, set := range []CandidateSet{left, right} {
		iterator := set.Iterator()
		for value, ok := iterator.Next(); ok; value, ok = iterator.Next() {
			values = append(values, value)
		}
	}
	return NewCandidateSet(binding, values)
}

func compatibleCandidateBindings(left, right CandidateSet) (CandidateBinding, error) {
	if left == nil || right == nil {
		return CandidateBinding{}, errors.New("candidate sets are required")
	}
	binding := left.Binding()
	if !binding.Compatible(right.Binding()) {
		return CandidateBinding{}, NewError(ReasonCandidateContextMismatch, "combine candidates", "candidate sets use different snapshot or security bindings", nil)
	}
	return binding, nil
}
