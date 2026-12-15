package target

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/google/uuid"
	lexicalcodec "github.com/myceldb/mycel/internal/search/lexical/codec"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

type PostingIterator struct {
	mu       sync.Mutex
	state    lexicalsegment.IteratorState
	postings []lexicalcodec.Posting
	index    int
	err      error
}

func (r *Reader) Postings(lexicalFieldID, term string) (*PostingIterator, error) {
	if r == nil {
		return nil, ErrClosed
	}
	fieldID, err := uuid.Parse(strings.TrimSpace(lexicalFieldID))
	if err != nil || fieldID == uuid.Nil || !utf8.ValidString(term) || term == "" {
		return nil, fmt.Errorf("%w: field identity and normalized term are required", ErrInvalidArgument)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, ErrClosed
	}
	canonical := fieldID.String()
	for _, entry := range r.index.Terms {
		if entry.LexicalFieldID == canonical && entry.Term == term {
			postings := make([]lexicalcodec.Posting, len(entry.Postings))
			for index, posting := range entry.Postings {
				postings[index] = posting
				postings[index].Occurrences = append([]lexicalcodec.Occurrence(nil), posting.Occurrences...)
			}
			return &PostingIterator{state: lexicalsegment.IteratorBeforeFirst, postings: postings, index: -1}, nil
		}
	}
	return &PostingIterator{state: lexicalsegment.IteratorBeforeFirst, index: -1}, nil
}

func (i *PostingIterator) State() lexicalsegment.IteratorState {
	if i == nil {
		return lexicalsegment.IteratorFailed
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.state
}

func (i *PostingIterator) Next(ctx context.Context) (bool, error) {
	if i == nil {
		return false, ErrClosed
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.state == lexicalsegment.IteratorFailed {
		return false, i.err
	}
	if i.state == lexicalsegment.IteratorExhausted {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, i.fail(err)
	}
	i.index++
	if i.index >= len(i.postings) {
		i.state = lexicalsegment.IteratorExhausted
		return false, nil
	}
	i.state = lexicalsegment.IteratorPositioned
	return true, nil
}

func (i *PostingIterator) Advance(ctx context.Context, target uint32) (bool, error) {
	if i == nil {
		return false, ErrClosed
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.state == lexicalsegment.IteratorFailed {
		return false, i.err
	}
	if i.state == lexicalsegment.IteratorExhausted {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, i.fail(err)
	}
	if i.state == lexicalsegment.IteratorPositioned && i.postings[i.index].DocumentID >= target {
		return true, nil
	}
	start := i.index + 1
	if i.state == lexicalsegment.IteratorBeforeFirst {
		start = 0
	}
	for index := start; index < len(i.postings); index++ {
		if err := ctx.Err(); err != nil {
			return false, i.fail(err)
		}
		if i.postings[index].DocumentID >= target {
			i.index = index
			i.state = lexicalsegment.IteratorPositioned
			return true, nil
		}
	}
	i.index = len(i.postings)
	i.state = lexicalsegment.IteratorExhausted
	return false, nil
}

func (i *PostingIterator) Current() (lexicalcodec.Posting, error) {
	if i == nil {
		return lexicalcodec.Posting{}, ErrClosed
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.state != lexicalsegment.IteratorPositioned || i.index < 0 || i.index >= len(i.postings) {
		if i.state == lexicalsegment.IteratorFailed {
			return lexicalcodec.Posting{}, i.err
		}
		return lexicalcodec.Posting{}, ErrIteratorState
	}
	posting := i.postings[i.index]
	posting.Occurrences = append([]lexicalcodec.Occurrence(nil), posting.Occurrences...)
	return posting, nil
}

func (i *PostingIterator) fail(err error) error {
	i.state = lexicalsegment.IteratorFailed
	i.err = err
	return err
}
