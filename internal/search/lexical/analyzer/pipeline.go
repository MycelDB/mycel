package analyzer

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
	"golang.org/x/text/unicode/norm"
)

const (
	PipelineRuntimeVersion = "mycel-lexical-analyzer-runtime-v1"
	OffsetUnitUTF8Bytes    = "UTF8_BYTES"

	maximumCharacterFilters           = 8
	maximumTokenFilters               = 16
	maximumMappings                   = 1024
	maximumMappingBytes               = 4096
	MaximumAnalyzerStopWordBytes      = 1 << 20
	MaximumAnalyzerMappedRunes        = int(lexicalsegment.MaximumMutableDocumentBytes / 128)
	MaximumAnalyzerMappingComparisons = 4 << 20
)

var ErrInvalidPipeline = errors.New("lexical analyzer: invalid pipeline")

type PipelineToken struct {
	Term              string `json:"term"`
	Position          uint32 `json:"position"`
	PositionIncrement uint32 `json:"position_increment"`
	StartByte         uint32 `json:"start_byte"`
	EndByte           uint32 `json:"end_byte"`
	Original          bool   `json:"original,omitempty"`
}

type CompiledPipeline struct {
	spec                     analyzercatalog.Pipeline
	characterFilters         []compiledCharacterFilter
	tokenizer                string
	tokenFilters             []compiledTokenFilter
	compatibilityFingerprint string
}

type CompiledVersion struct {
	VersionID                analyzercatalog.VersionID
	StructuralFingerprint    string
	Index                    CompiledPipeline
	Search                   CompiledPipeline
	CompatibilityFingerprint string
}

type compiledCharacterFilter struct {
	implementation string
	mappings       map[rune][]mappingRule
}

type mappingRule struct {
	from []rune
	to   []rune
}

type compiledTokenFilter struct {
	implementation   string
	stopWords        map[string]struct{}
	language         string
	preserveOriginal bool
}

type mappedRune struct {
	value     rune
	startByte int
	endByte   int
}

type rawToken struct {
	term      string
	position  uint32
	startByte int
	endByte   int
	original  bool
}

func ValidatePipeline(spec analyzercatalog.Pipeline) error {
	_, err := CompilePipeline(spec)
	return err
}

func CompileVersion(version analyzercatalog.Version) (CompiledVersion, error) {
	if strings.TrimSpace(string(version.ID)) == "" || strings.TrimSpace(version.StructuralFingerprint) == "" {
		return CompiledVersion{}, fmt.Errorf("%w: analyzer version identity and structural fingerprint are required", ErrInvalidPipeline)
	}
	if version.Lifecycle != catalogmodel.LifecycleActive || version.Readiness != catalogmodel.ReadinessReady {
		return CompiledVersion{}, fmt.Errorf("%w: analyzer version must be active and ready", ErrInvalidPipeline)
	}
	index, err := CompilePipeline(version.IndexPipeline)
	if err != nil {
		return CompiledVersion{}, fmt.Errorf("index pipeline: %w", err)
	}
	search, err := CompilePipeline(version.SearchPipeline)
	if err != nil {
		return CompiledVersion{}, fmt.Errorf("search pipeline: %w", err)
	}
	fingerprint, err := digestPipelineContract(struct {
		Runtime               string `json:"runtime"`
		Unicode               string `json:"unicode"`
		VersionID             string `json:"version_id"`
		StructuralFingerprint string `json:"structural_fingerprint"`
		Index                 string `json:"index"`
		Search                string `json:"search"`
	}{PipelineRuntimeVersion, unicode.Version, string(version.ID), version.StructuralFingerprint, index.compatibilityFingerprint, search.compatibilityFingerprint})
	if err != nil {
		return CompiledVersion{}, err
	}
	return CompiledVersion{VersionID: version.ID, StructuralFingerprint: version.StructuralFingerprint, Index: index, Search: search, CompatibilityFingerprint: fingerprint}, nil
}

func CompilePipeline(spec analyzercatalog.Pipeline) (CompiledPipeline, error) {
	if len(spec.CharacterFilters) > maximumCharacterFilters || len(spec.TokenFilters) > maximumTokenFilters {
		return CompiledPipeline{}, fmt.Errorf("%w: component count exceeds the accepted bound", ErrInvalidPipeline)
	}
	if spec.EmitOffsets {
		if strings.TrimSpace(spec.OffsetUnit) != OffsetUnitUTF8Bytes {
			return CompiledPipeline{}, fmt.Errorf("%w: offset_unit must be UTF8_BYTES when offsets are enabled", ErrInvalidPipeline)
		}
	} else if unit := strings.TrimSpace(spec.OffsetUnit); unit != "" && unit != OffsetUnitUTF8Bytes {
		return CompiledPipeline{}, fmt.Errorf("%w: unsupported offset_unit %q", ErrInvalidPipeline, unit)
	}

	seenIDs := make(map[string]struct{})
	validateComponent := func(component analyzercatalog.Component, kind analyzercatalog.ComponentKind, path string) (string, error) {
		if component.Kind != kind {
			return "", fmt.Errorf("%w: %s has kind %q, want %q", ErrInvalidPipeline, path, component.Kind, kind)
		}
		implementation := strings.ToLower(strings.TrimSpace(component.Implementation))
		if implementation == "" {
			return "", fmt.Errorf("%w: %s implementation is required", ErrInvalidPipeline, path)
		}
		if id := strings.TrimSpace(component.ComponentID); id != "" {
			if _, duplicate := seenIDs[id]; duplicate {
				return "", fmt.Errorf("%w: component_id %q is duplicated", ErrInvalidPipeline, id)
			}
			seenIDs[id] = struct{}{}
		}
		return implementation, nil
	}

	compiled := CompiledPipeline{spec: clonePipeline(spec)}
	for index, component := range spec.CharacterFilters {
		implementation, err := validateComponent(component, analyzercatalog.ComponentCharacterFilter, fmt.Sprintf("character_filters[%d]", index))
		if err != nil {
			return CompiledPipeline{}, err
		}
		filter := compiledCharacterFilter{implementation: implementation}
		switch implementation {
		case "html_strip":
			if err := requireNoParameters(component.Parameters, implementation); err != nil {
				return CompiledPipeline{}, err
			}
		case "mapping":
			mappings, err := compileMappings(component.Parameters)
			if err != nil {
				return CompiledPipeline{}, err
			}
			filter.mappings = mappings
		default:
			return CompiledPipeline{}, fmt.Errorf("%w: unsupported character filter %q", ErrInvalidPipeline, implementation)
		}
		compiled.characterFilters = append(compiled.characterFilters, filter)
	}

	implementation, err := validateComponent(spec.Tokenizer, analyzercatalog.ComponentTokenizer, "tokenizer")
	if err != nil {
		return CompiledPipeline{}, err
	}
	if err := requireNoParameters(spec.Tokenizer.Parameters, implementation); err != nil {
		return CompiledPipeline{}, err
	}
	switch implementation {
	case "standard", "keyword", "technical":
		compiled.tokenizer = implementation
	default:
		return CompiledPipeline{}, fmt.Errorf("%w: unsupported tokenizer %q", ErrInvalidPipeline, implementation)
	}

	for index, component := range spec.TokenFilters {
		implementation, err := validateComponent(component, analyzercatalog.ComponentTokenFilter, fmt.Sprintf("token_filters[%d]", index))
		if err != nil {
			return CompiledPipeline{}, err
		}
		filter := compiledTokenFilter{implementation: implementation}
		switch implementation {
		case "lowercase":
			if err := requireNoParameters(component.Parameters, implementation); err != nil {
				return CompiledPipeline{}, err
			}
		case "stop":
			words, err := compileStopWords(component.Parameters)
			if err != nil {
				return CompiledPipeline{}, err
			}
			filter.stopWords = words
		case "stemmer":
			language, err := requiredLanguage(component.Parameters)
			if err != nil {
				return CompiledPipeline{}, err
			}
			filter.language = language
		case "asciifolding":
			preserve, err := optionalBooleanOnly(component.Parameters, "preserve_original")
			if err != nil {
				return CompiledPipeline{}, err
			}
			filter.preserveOriginal = preserve
		default:
			return CompiledPipeline{}, fmt.Errorf("%w: unsupported token filter %q", ErrInvalidPipeline, implementation)
		}
		compiled.tokenFilters = append(compiled.tokenFilters, filter)
	}

	fingerprint, err := digestPipelineContract(struct {
		Runtime string                   `json:"runtime"`
		Unicode string                   `json:"unicode"`
		Spec    analyzercatalog.Pipeline `json:"spec"`
	}{PipelineRuntimeVersion, unicode.Version, compiled.spec})
	if err != nil {
		return CompiledPipeline{}, err
	}
	compiled.compatibilityFingerprint = fingerprint
	return compiled, nil
}

func (p CompiledPipeline) CompatibilityFingerprint() string { return p.compatibilityFingerprint }
func (p CompiledPipeline) EmitsPositions() bool             { return p.spec.EmitPositions }
func (p CompiledPipeline) EmitsOffsets() bool               { return p.spec.EmitOffsets }

func (p CompiledPipeline) Analyze(text string) ([]PipelineToken, error) {
	if !utf8.ValidString(text) {
		return nil, fmt.Errorf("%w: source text is not valid UTF-8", ErrInvalidPipeline)
	}
	if len(text) > int(lexicalsegment.MaximumSourceValueBytes) {
		return nil, fmt.Errorf("%w: source text exceeds %d bytes", ErrInvalidPipeline, lexicalsegment.MaximumSourceValueBytes)
	}
	mapped, err := sourceRunes(text)
	if err != nil {
		return nil, err
	}
	for _, filter := range p.characterFilters {
		switch filter.implementation {
		case "html_strip":
			mapped, err = stripHTML(mapped)
		case "mapping":
			mapped, err = applyMappings(mapped, filter.mappings)
		}
		if err != nil {
			return nil, err
		}
	}
	mapped, err = normalizeMappedNFC(mapped)
	if err != nil {
		return nil, err
	}

	var tokens []rawToken
	switch p.tokenizer {
	case "standard":
		tokens, err = tokenizeStandard(mapped)
	case "keyword":
		tokens, err = tokenizeKeyword(mapped)
	case "technical":
		tokens, err = tokenizeTechnical(mapped)
	default:
		return nil, fmt.Errorf("%w: compiled tokenizer is unavailable", ErrInvalidPipeline)
	}
	if err != nil {
		return nil, err
	}
	for _, filter := range p.tokenFilters {
		switch filter.implementation {
		case "lowercase":
			for index := range tokens {
				tokens[index].term = strings.ToLower(tokens[index].term)
			}
		case "stop":
			filtered := tokens[:0]
			for _, token := range tokens {
				if _, stop := filter.stopWords[token.term]; !stop {
					filtered = append(filtered, token)
				}
			}
			tokens = filtered
		case "stemmer":
			for index := range tokens {
				tokens[index].term = stem(tokens[index].term, filter.language)
			}
		case "asciifolding":
			capacity := len(tokens)
			if filter.preserveOriginal && capacity <= int(lexicalsegment.MaximumTokensPerDocument)/2 {
				capacity *= 2
			}
			filtered := make([]rawToken, 0, capacity)
			for _, token := range tokens {
				folded := asciiFold(token.term)
				if filter.preserveOriginal && folded != token.term {
					if len(filtered)+2 > int(lexicalsegment.MaximumTokensPerDocument) {
						return nil, fmt.Errorf("%w: token count exceeds %d", ErrInvalidPipeline, lexicalsegment.MaximumTokensPerDocument)
					}
					filtered = append(filtered, token)
					copy := token
					copy.term = folded
					copy.original = false
					filtered = append(filtered, copy)
				} else {
					if len(filtered) >= int(lexicalsegment.MaximumTokensPerDocument) {
						return nil, fmt.Errorf("%w: token count exceeds %d", ErrInvalidPipeline, lexicalsegment.MaximumTokensPerDocument)
					}
					token.term = folded
					filtered = append(filtered, token)
				}
			}
			tokens = filtered
		}
	}

	out := make([]PipelineToken, 0, len(tokens))
	var previousPosition uint32
	havePosition := false
	for _, token := range tokens {
		if token.term == "" {
			continue
		}
		if len(token.term) > int(lexicalsegment.MaximumNormalizedTermBytes) {
			return nil, fmt.Errorf("%w: normalized term exceeds %d bytes", ErrInvalidPipeline, lexicalsegment.MaximumNormalizedTermBytes)
		}
		if len(out) >= int(lexicalsegment.MaximumTokensPerDocument) {
			return nil, fmt.Errorf("%w: token count exceeds %d", ErrInvalidPipeline, lexicalsegment.MaximumTokensPerDocument)
		}
		value := PipelineToken{Term: token.term, Original: token.original}
		if p.spec.EmitPositions {
			value.Position = token.position
			if !havePosition {
				value.PositionIncrement = token.position + 1
			} else if token.position > previousPosition {
				value.PositionIncrement = token.position - previousPosition
			}
			previousPosition = token.position
			havePosition = true
		}
		if p.spec.EmitOffsets {
			if token.startByte < 0 || token.endByte < token.startByte || token.endByte > len(text) {
				return nil, fmt.Errorf("%w: tokenizer produced an invalid source offset", ErrInvalidPipeline)
			}
			value.StartByte = uint32(token.startByte)
			value.EndByte = uint32(token.endByte)
		}
		out = append(out, value)
	}
	return out, nil
}

func sourceRunes(text string) ([]mappedRune, error) {
	runeCount := utf8.RuneCountInString(text)
	if runeCount > MaximumAnalyzerMappedRunes {
		return nil, fmt.Errorf("%w: source rune count exceeds %d", ErrInvalidPipeline, MaximumAnalyzerMappedRunes)
	}
	out := make([]mappedRune, 0, runeCount)
	for start, value := range text {
		_, width := utf8.DecodeRuneInString(text[start:])
		out = append(out, mappedRune{value: value, startByte: start, endByte: start + width})
	}
	return out, nil
}

func normalizeMappedNFC(input []mappedRune) ([]mappedRune, error) {
	if len(input) == 0 {
		return nil, nil
	}
	var builder strings.Builder
	byteStarts := make([]int, len(input)+1)
	for index, value := range input {
		byteStarts[index] = builder.Len()
		builder.WriteRune(value.value)
	}
	byteStarts[len(input)] = builder.Len()
	text := builder.String()
	var iterator norm.Iter
	iterator.InitString(norm.NFC, text)
	out := make([]mappedRune, 0, len(input))
	segmentStart := 0
	for !iterator.Done() {
		normalized := iterator.Next()
		segmentEnd := iterator.Pos()
		first := sort.Search(len(input), func(index int) bool { return byteStarts[index+1] > segmentStart })
		last := sort.Search(len(input), func(index int) bool { return byteStarts[index] >= segmentEnd })
		if first >= len(input) {
			break
		}
		if last <= first {
			last = first + 1
		}
		sourceStart := input[first].startByte
		sourceEnd := input[last-1].endByte
		for len(normalized) > 0 {
			if len(out) >= MaximumAnalyzerMappedRunes {
				return nil, fmt.Errorf("%w: normalized rune count exceeds %d", ErrInvalidPipeline, MaximumAnalyzerMappedRunes)
			}
			value, width := utf8.DecodeRune(normalized)
			out = append(out, mappedRune{value: value, startByte: sourceStart, endByte: sourceEnd})
			normalized = normalized[width:]
		}
		segmentStart = segmentEnd
	}
	return out, nil
}

func stripHTML(input []mappedRune) ([]mappedRune, error) {
	out := make([]mappedRune, 0, len(input))
	for index := 0; index < len(input); {
		if input[index].value == '<' {
			end := index + 1
			for end < len(input) && input[end].value != '>' {
				end++
			}
			if end < len(input) {
				var err error
				out, err = appendMappedSpace(out, input[index].startByte, input[end].endByte)
				if err != nil {
					return nil, err
				}
				index = end + 1
				continue
			}
			if len(input)-index > MaximumAnalyzerMappedRunes-len(out) {
				return nil, fmt.Errorf("%w: character-filter output exceeds %d runes", ErrInvalidPipeline, MaximumAnalyzerMappedRunes)
			}
			out = append(out, input[index:]...)
			return out, nil
		}
		if input[index].value == '&' {
			end := index + 1
			for end < len(input) && end-index <= 32 && input[end].value != ';' {
				end++
			}
			if end < len(input) && input[end].value == ';' {
				var entity strings.Builder
				for _, value := range input[index : end+1] {
					entity.WriteRune(value.value)
				}
				decoded := html.UnescapeString(entity.String())
				if decoded != entity.String() {
					for _, value := range decoded {
						if len(out) >= MaximumAnalyzerMappedRunes {
							return nil, fmt.Errorf("%w: character-filter output exceeds %d runes", ErrInvalidPipeline, MaximumAnalyzerMappedRunes)
						}
						out = append(out, mappedRune{value: value, startByte: input[index].startByte, endByte: input[end].endByte})
					}
					index = end + 1
					continue
				}
			}
		}
		if len(out) >= MaximumAnalyzerMappedRunes {
			return nil, fmt.Errorf("%w: character-filter output exceeds %d runes", ErrInvalidPipeline, MaximumAnalyzerMappedRunes)
		}
		out = append(out, input[index])
		index++
	}
	return out, nil
}

func appendMappedSpace(out []mappedRune, start, end int) ([]mappedRune, error) {
	if len(out) > 0 && unicode.IsSpace(out[len(out)-1].value) {
		return out, nil
	}
	if len(out) >= MaximumAnalyzerMappedRunes {
		return nil, fmt.Errorf("%w: character-filter output exceeds %d runes", ErrInvalidPipeline, MaximumAnalyzerMappedRunes)
	}
	return append(out, mappedRune{value: ' ', startByte: start, endByte: end}), nil
}

func applyMappings(input []mappedRune, mappings map[rune][]mappingRule) ([]mappedRune, error) {
	out := make([]mappedRune, 0, len(input))
	comparisons := 0
	for index := 0; index < len(input); {
		matched := false
		for _, mapping := range mappings[input[index].value] {
			equal, err := mappedRunesEqual(input, index, mapping.from, &comparisons)
			if err != nil {
				return nil, err
			}
			if !equal {
				continue
			}
			start := input[index].startByte
			end := input[index+len(mapping.from)-1].endByte
			if len(mapping.to) > MaximumAnalyzerMappedRunes-len(out) {
				return nil, fmt.Errorf("%w: mapping output exceeds %d runes", ErrInvalidPipeline, MaximumAnalyzerMappedRunes)
			}
			for _, value := range mapping.to {
				out = append(out, mappedRune{value: value, startByte: start, endByte: end})
			}
			index += len(mapping.from)
			matched = true
			break
		}
		if !matched {
			if len(out) >= MaximumAnalyzerMappedRunes {
				return nil, fmt.Errorf("%w: mapping output exceeds %d runes", ErrInvalidPipeline, MaximumAnalyzerMappedRunes)
			}
			out = append(out, input[index])
			index++
		}
	}
	return out, nil
}

func mappedRunesEqual(input []mappedRune, start int, want []rune, comparisons *int) (bool, error) {
	if len(want) == 0 || start+len(want) > len(input) {
		return false, nil
	}
	for index, value := range want {
		(*comparisons)++
		if *comparisons > MaximumAnalyzerMappingComparisons {
			return false, fmt.Errorf("%w: mapping comparisons exceed %d", ErrInvalidPipeline, MaximumAnalyzerMappingComparisons)
		}
		if input[start+index].value != value {
			return false, nil
		}
	}
	return true, nil
}

func tokenizeStandard(input []mappedRune) ([]rawToken, error) {
	var out []rawToken
	position := uint32(0)
	for index := 0; index < len(input); {
		if !isTokenRune(input[index].value) {
			index++
			continue
		}
		end := index + 1
		for end < len(input) && isTokenRune(input[end].value) {
			end++
		}
		token := makeRawToken(input[index:end], position, false)
		if len(token.term) > int(lexicalsegment.MaximumNormalizedTermBytes) {
			return nil, fmt.Errorf("%w: normalized term exceeds %d bytes", ErrInvalidPipeline, lexicalsegment.MaximumNormalizedTermBytes)
		}
		if len(out) >= int(lexicalsegment.MaximumTokensPerDocument) {
			return nil, fmt.Errorf("%w: token count exceeds %d", ErrInvalidPipeline, lexicalsegment.MaximumTokensPerDocument)
		}
		out = append(out, token)
		position++
		index = end
	}
	return out, nil
}

func tokenizeKeyword(input []mappedRune) ([]rawToken, error) {
	if len(input) == 0 {
		return nil, nil
	}
	token := makeRawToken(input, 0, false)
	if len(token.term) > int(lexicalsegment.MaximumNormalizedTermBytes) {
		return nil, fmt.Errorf("%w: normalized term exceeds %d bytes", ErrInvalidPipeline, lexicalsegment.MaximumNormalizedTermBytes)
	}
	return []rawToken{token}, nil
}

func tokenizeTechnical(input []mappedRune) ([]rawToken, error) {
	var out []rawToken
	position := uint32(0)
	for index := 0; index < len(input); {
		if !isTechnicalRune(input[index].value) {
			index++
			continue
		}
		end := index + 1
		for end < len(input) && isTechnicalRune(input[end].value) {
			end++
		}
		for index < end && !isTokenRune(input[index].value) {
			index++
		}
		for end > index && !isTokenRune(input[end-1].value) {
			end--
		}
		if index == end {
			continue
		}
		span := input[index:end]
		parts := technicalParts(span)
		whole := makeRawToken(span, position, true)
		if len(whole.term) > int(lexicalsegment.MaximumNormalizedTermBytes) {
			return nil, fmt.Errorf("%w: normalized term exceeds %d bytes", ErrInvalidPipeline, lexicalsegment.MaximumNormalizedTermBytes)
		}
		if len(out) >= int(lexicalsegment.MaximumTokensPerDocument) {
			return nil, fmt.Errorf("%w: token count exceeds %d", ErrInvalidPipeline, lexicalsegment.MaximumTokensPerDocument)
		}
		out = append(out, whole)
		if len(parts) > 1 {
			for partIndex, part := range parts {
				token := makeRawToken(span[part[0]:part[1]], position+uint32(partIndex), false)
				if len(token.term) > int(lexicalsegment.MaximumNormalizedTermBytes) {
					return nil, fmt.Errorf("%w: normalized term exceeds %d bytes", ErrInvalidPipeline, lexicalsegment.MaximumNormalizedTermBytes)
				}
				if len(out) >= int(lexicalsegment.MaximumTokensPerDocument) {
					return nil, fmt.Errorf("%w: token count exceeds %d", ErrInvalidPipeline, lexicalsegment.MaximumTokensPerDocument)
				}
				out = append(out, token)
			}
			position += uint32(len(parts))
		} else {
			position++
		}
		index = end
	}
	return out, nil
}

func makeRawToken(values []mappedRune, position uint32, original bool) rawToken {
	var builder strings.Builder
	for _, value := range values {
		builder.WriteRune(value.value)
	}
	return rawToken{term: builder.String(), position: position, startByte: values[0].startByte, endByte: values[len(values)-1].endByte, original: original}
}

func technicalParts(values []mappedRune) [][2]int {
	var out [][2]int
	start := -1
	flush := func(end int) {
		if start >= 0 && end > start {
			out = append(out, [2]int{start, end})
		}
		start = -1
	}
	for index, value := range values {
		if !isTokenRune(value.value) {
			flush(index)
			continue
		}
		if start < 0 {
			start = index
			continue
		}
		previous := values[index-1].value
		nextLower := index+1 < len(values) && unicode.IsLower(values[index+1].value)
		boundary := unicode.IsDigit(previous) && unicode.IsLetter(value.value) || unicode.IsLower(previous) && unicode.IsUpper(value.value) || unicode.IsUpper(previous) && unicode.IsUpper(value.value) && nextLower
		if boundary {
			flush(index)
			start = index
		}
	}
	flush(len(values))
	return out
}

func isTechnicalRune(value rune) bool {
	return isTokenRune(value) || strings.ContainsRune("._-/+#:@", value)
}

func compileMappings(parameters map[string]catalogmodel.ParameterValue) (map[rune][]mappingRule, error) {
	if len(parameters) != 1 {
		return nil, fmt.Errorf("%w: mapping requires only the mappings string-list parameter", ErrInvalidPipeline)
	}
	parameter, ok := parameters["mappings"]
	if !ok || parameter.Kind != catalogmodel.ParameterStringList || len(parameter.StringList) == 0 || len(parameter.StringList) > maximumMappings {
		return nil, fmt.Errorf("%w: mapping mappings must be a non-empty bounded string list", ErrInvalidPipeline)
	}
	seen := make(map[string]struct{}, len(parameter.StringList))
	out := make([]mappingRule, 0, len(parameter.StringList))
	for _, raw := range parameter.StringList {
		if len(raw) > maximumMappingBytes {
			return nil, fmt.Errorf("%w: mapping entry exceeds %d bytes", ErrInvalidPipeline, maximumMappingBytes)
		}
		parts := strings.SplitN(raw, "=>", 2)
		if len(parts) != 2 || parts[0] == "" || !utf8.ValidString(parts[0]) || !utf8.ValidString(parts[1]) {
			return nil, fmt.Errorf("%w: mapping entries must use non-empty UTF-8 source=>replacement form", ErrInvalidPipeline)
		}
		if _, duplicate := seen[parts[0]]; duplicate {
			return nil, fmt.Errorf("%w: mapping source %q is duplicated", ErrInvalidPipeline, parts[0])
		}
		seen[parts[0]] = struct{}{}
		out = append(out, mappingRule{from: []rune(parts[0]), to: []rune(parts[1])})
	}
	buckets := make(map[rune][]mappingRule)
	for _, mapping := range out {
		buckets[mapping.from[0]] = append(buckets[mapping.from[0]], mapping)
	}
	for first := range buckets {
		values := buckets[first]
		sort.Slice(values, func(left, right int) bool {
			if len(values[left].from) == len(values[right].from) {
				return string(values[left].from) < string(values[right].from)
			}
			return len(values[left].from) > len(values[right].from)
		})
		buckets[first] = values
	}
	return buckets, nil
}

func compileStopWords(parameters map[string]catalogmodel.ParameterValue) (map[string]struct{}, error) {
	if len(parameters) != 1 {
		return nil, fmt.Errorf("%w: stop requires exactly one of language or words", ErrInvalidPipeline)
	}
	if value, ok := parameters["language"]; ok {
		if value.Kind != catalogmodel.ParameterString {
			return nil, fmt.Errorf("%w: stop language must be a string", ErrInvalidPipeline)
		}
		language := strings.ToLower(strings.TrimSpace(value.String))
		words, ok := builtinStopWords[language]
		if !ok {
			return nil, fmt.Errorf("%w: unsupported stop-word language %q", ErrInvalidPipeline, language)
		}
		return stringSet(words), nil
	}
	value, ok := parameters["words"]
	if !ok || value.Kind != catalogmodel.ParameterStringList || len(value.StringList) == 0 || len(value.StringList) > 4096 {
		return nil, fmt.Errorf("%w: stop words must be a non-empty bounded string list", ErrInvalidPipeline)
	}
	words := make([]string, 0, len(value.StringList))
	totalBytes := 0
	for _, word := range value.StringList {
		word = norm.NFC.String(strings.TrimSpace(word))
		if word == "" || len(word) > int(lexicalsegment.MaximumNormalizedTermBytes) {
			return nil, fmt.Errorf("%w: stop word is empty or too large", ErrInvalidPipeline)
		}
		totalBytes += len(word)
		if totalBytes > MaximumAnalyzerStopWordBytes {
			return nil, fmt.Errorf("%w: stop words exceed %d admitted bytes", ErrInvalidPipeline, MaximumAnalyzerStopWordBytes)
		}
		words = append(words, word)
	}
	return stringSet(words), nil
}

func requiredLanguage(parameters map[string]catalogmodel.ParameterValue) (string, error) {
	if len(parameters) != 1 {
		return "", fmt.Errorf("%w: stemmer requires only the language parameter", ErrInvalidPipeline)
	}
	value, ok := parameters["language"]
	if !ok || value.Kind != catalogmodel.ParameterString {
		return "", fmt.Errorf("%w: stemmer language must be a string", ErrInvalidPipeline)
	}
	language := strings.ToLower(strings.TrimSpace(value.String))
	if language != "english" && language != "french" {
		return "", fmt.Errorf("%w: unsupported stemmer language %q", ErrInvalidPipeline, language)
	}
	return language, nil
}

func optionalBooleanOnly(parameters map[string]catalogmodel.ParameterValue, name string) (bool, error) {
	if len(parameters) == 0 {
		return false, nil
	}
	if len(parameters) != 1 {
		return false, fmt.Errorf("%w: only %s is accepted", ErrInvalidPipeline, name)
	}
	value, ok := parameters[name]
	if !ok || value.Kind != catalogmodel.ParameterBoolean {
		return false, fmt.Errorf("%w: %s must be a boolean", ErrInvalidPipeline, name)
	}
	return value.Boolean, nil
}

func requireNoParameters(parameters map[string]catalogmodel.ParameterValue, implementation string) error {
	if len(parameters) != 0 {
		return fmt.Errorf("%w: %s does not accept parameters", ErrInvalidPipeline, implementation)
	}
	return nil
}

func stringSet(values []string) map[string]struct{} {
	out := make(map[string]struct{}, len(values))
	for _, value := range values {
		out[value] = struct{}{}
	}
	return out
}

func stem(term, language string) string {
	switch language {
	case "english":
		return stemEnglish(term)
	case "french":
		return stemFrench(term)
	default:
		return term
	}
}

func stemEnglish(term string) string {
	if len([]rune(term)) <= 3 {
		return term
	}
	term = strings.TrimSuffix(term, "'s")
	for _, suffix := range []string{"ingly", "edly", "ing", "ed"} {
		if base, ok := trimSuffixMin(term, suffix, 3); ok {
			term = undoubleFinalASCII(base)
			break
		}
	}
	for _, rule := range []struct{ suffix, replacement string }{{"ies", "y"}, {"sses", "ss"}, {"ness", ""}, {"ment", ""}, {"ly", ""}, {"s", ""}} {
		if base, ok := trimSuffixMin(term, rule.suffix, 3); ok {
			term = base + rule.replacement
			break
		}
	}
	return term
}

func stemFrench(term string) string {
	if len([]rune(term)) <= 3 {
		return term
	}
	for _, rule := range []struct{ suffix, replacement string }{
		{"issements", ""}, {"issement", ""}, {"atrices", ""}, {"ateurs", ""}, {"ations", ""},
		{"ements", ""}, {"ement", ""}, {"atrice", ""}, {"ateur", ""}, {"ation", ""},
		{"iques", ""}, {"ique", ""}, {"ités", ""}, {"ité", ""}, {"ives", ""}, {"ive", ""},
		{"euses", ""}, {"euse", ""}, {"s", ""}, {"x", ""},
	} {
		if base, ok := trimSuffixMin(term, rule.suffix, 3); ok {
			return base + rule.replacement
		}
	}
	return term
}

func trimSuffixMin(term, suffix string, minimumRunes int) (string, bool) {
	if !strings.HasSuffix(term, suffix) {
		return "", false
	}
	base := strings.TrimSuffix(term, suffix)
	return base, len([]rune(base)) >= minimumRunes
}

func undoubleFinalASCII(term string) string {
	if len(term) < 2 {
		return term
	}
	last := term[len(term)-1]
	if term[len(term)-2] == last && strings.ContainsRune("bdgmnprt", rune(last)) {
		return term[:len(term)-1]
	}
	return term
}

func asciiFold(value string) string {
	decomposed := norm.NFD.String(value)
	var builder strings.Builder
	for _, item := range decomposed {
		if unicode.Is(unicode.Mn, item) {
			continue
		}
		builder.WriteRune(item)
	}
	return builder.String()
}

func clonePipeline(input analyzercatalog.Pipeline) analyzercatalog.Pipeline {
	out := input
	out.CharacterFilters = append([]analyzercatalog.Component(nil), input.CharacterFilters...)
	out.TokenFilters = append([]analyzercatalog.Component(nil), input.TokenFilters...)
	for index := range out.CharacterFilters {
		out.CharacterFilters[index].Parameters = cloneParameters(out.CharacterFilters[index].Parameters)
	}
	out.Tokenizer.Parameters = cloneParameters(input.Tokenizer.Parameters)
	for index := range out.TokenFilters {
		out.TokenFilters[index].Parameters = cloneParameters(out.TokenFilters[index].Parameters)
	}
	return out
}

func cloneParameters(input map[string]catalogmodel.ParameterValue) map[string]catalogmodel.ParameterValue {
	if len(input) == 0 {
		return nil
	}
	out := make(map[string]catalogmodel.ParameterValue, len(input))
	for key, value := range input {
		value.StringList = append([]string(nil), value.StringList...)
		out[key] = value
	}
	return out
}

func digestPipelineContract(value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:]), nil
}

var builtinStopWords = map[string][]string{
	"english": {"a", "an", "and", "are", "as", "at", "be", "by", "for", "from", "in", "is", "it", "of", "on", "or", "that", "the", "this", "to", "was", "were", "with"},
	"french":  {"au", "aux", "avec", "ce", "ces", "dans", "de", "des", "du", "elle", "en", "et", "il", "la", "le", "les", "ou", "par", "pour", "que", "qui", "sur", "un", "une"},
}
