package parser

import "github.com/myceldb/mycel/internal/search/lexical/query"

// SourceNode preserves raw term and phrase values for immutable search-time
// analyzer binding. It shares the legacy parser's syntax and rejection rules
// without applying the legacy analyzer.
type SourceNode struct {
	Kind     query.Kind
	Value    string
	Children []*SourceNode
}

func ParseSource(input string) (*SourceNode, error) {
	p := &sourceParser{lexer: newLexer(input)}
	if err := p.advance(); err != nil {
		return nil, err
	}
	if p.current.kind == tokenEOF {
		return nil, &ParseError{Message: "query is empty", Position: 0}
	}
	expression, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.current.kind != tokenEOF {
		return nil, &ParseError{Message: "unexpected token " + p.current.literal, Position: p.current.pos}
	}
	return expression, nil
}

type sourceParser struct {
	lexer   *lexer
	current token
}

func (p *sourceParser) advance() error {
	token, err := p.lexer.next()
	if err != nil {
		return err
	}
	p.current = token
	return nil
}

func (p *sourceParser) parseOr() (*SourceNode, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.current.kind == tokenOR {
		if err := p.advance(); err != nil {
			return nil, err
		}
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = combineSource(query.KindOr, left, right)
	}
	return left, nil
}

func (p *sourceParser) parseAnd() (*SourceNode, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for {
		switch p.current.kind {
		case tokenAND:
			if err := p.advance(); err != nil {
				return nil, err
			}
			right, err := p.parseUnary()
			if err != nil {
				return nil, err
			}
			left = combineSource(query.KindAnd, left, right)
		case tokenTerm, tokenPhrase, tokenLParen, tokenNOT, tokenMinus:
			right, err := p.parseUnary()
			if err != nil {
				return nil, err
			}
			left = combineSource(query.KindAnd, left, right)
		default:
			return left, nil
		}
	}
}

func (p *sourceParser) parseUnary() (*SourceNode, error) {
	switch p.current.kind {
	case tokenNOT, tokenMinus:
		if err := p.advance(); err != nil {
			return nil, err
		}
		child, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &SourceNode{Kind: query.KindNot, Children: []*SourceNode{child}}, nil
	default:
		return p.parsePrimary()
	}
}

func (p *sourceParser) parsePrimary() (*SourceNode, error) {
	switch p.current.kind {
	case tokenTerm:
		literal, position := p.current.literal, p.current.pos
		if unsupported := unsupportedForms(literal); len(unsupported) != 0 {
			return nil, &ParseError{Message: "unsupported lexical query syntax: " + joinUnsupported(unsupported), Position: position, UnsupportedSyntax: unsupported}
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
		return &SourceNode{Kind: query.KindTerm, Value: literal}, nil
	case tokenPhrase:
		literal := p.current.literal
		if err := p.advance(); err != nil {
			return nil, err
		}
		return &SourceNode{Kind: query.KindPhrase, Value: literal}, nil
	case tokenLParen:
		position := p.current.pos
		if err := p.advance(); err != nil {
			return nil, err
		}
		expression, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if p.current.kind != tokenRParen {
			return nil, &ParseError{Message: "missing closing parenthesis", Position: position}
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
		return expression, nil
	default:
		return nil, &ParseError{Message: "expected term, phrase, or group", Position: p.current.pos}
	}
}

func combineSource(kind query.Kind, children ...*SourceNode) *SourceNode {
	flat := make([]*SourceNode, 0, len(children))
	for _, child := range children {
		if child == nil {
			continue
		}
		if child.Kind == kind && (kind == query.KindAnd || kind == query.KindOr) {
			flat = append(flat, child.Children...)
		} else {
			flat = append(flat, child)
		}
	}
	if len(flat) == 1 {
		return flat[0]
	}
	return &SourceNode{Kind: kind, Children: flat}
}

func joinUnsupported(values []string) string {
	out := ""
	for index, value := range values {
		if index != 0 {
			out += ", "
		}
		out += value
	}
	return out
}
