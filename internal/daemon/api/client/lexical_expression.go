package client

import (
	"fmt"

	lexicalexecution "github.com/myceldb/mycel/internal/search/lexical/execution"
	lexicalparser "github.com/myceldb/mycel/internal/search/lexical/parser"
	lexicalquery "github.com/myceldb/mycel/internal/search/lexical/query"
)

func lexicalSourceExpression(value *lexicalparser.SourceNode) (*lexicalexecution.Expression, error) {
	if value == nil {
		return nil, fmt.Errorf("lexical expression is empty")
	}
	children := make([]*lexicalexecution.Expression, 0, len(value.Children))
	for _, child := range value.Children {
		mapped, err := lexicalSourceExpression(child)
		if err != nil {
			return nil, err
		}
		children = append(children, mapped)
	}
	switch value.Kind {
	case lexicalquery.KindTerm:
		return lexicalexecution.Term(value.Value), nil
	case lexicalquery.KindPhrase:
		return lexicalexecution.Phrase(value.Value), nil
	case lexicalquery.KindNot:
		if len(children) != 1 {
			return nil, fmt.Errorf("lexical NOT expression is invalid")
		}
		return lexicalexecution.Not(children[0]), nil
	case lexicalquery.KindAnd:
		if len(children) < 2 {
			return nil, fmt.Errorf("lexical AND expression is invalid")
		}
		return lexicalexecution.And(children...), nil
	case lexicalquery.KindOr:
		if len(children) < 2 {
			return nil, fmt.Errorf("lexical OR expression is invalid")
		}
		return lexicalexecution.Or(children...), nil
	default:
		return nil, fmt.Errorf("lexical expression kind is unsupported")
	}
}
