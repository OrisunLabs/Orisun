package notation

import (
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/goccy/go-json"
)

type tokenKind uint8

const (
	endToken tokenKind = iota
	nameToken
	stringToken
	numberToken
	symbolToken
)

type token struct {
	kind   tokenKind
	text   string // a name or string as it reads, or anything else as written
	line   int
	spaced bool // whether space comes before it
	quoted bool // a name in backticks, which is never a word of the notation
	joined bool // a name with hyphens outside backticks
}

func (t token) String() string {
	switch t.kind {
	case endToken:
		return "the end"
	case stringToken:
		return strconv.Quote(t.text)
	case nameToken:
		if t.quoted {
			return "`" + t.text + "`"
		}
	}
	return `"` + t.text + `"`
}

func tokenize(source string) ([]token, error) {
	var tokens []token
	line, spaced := 1, true
	for at := 0; at < len(source); {
		rest := source[at:]
		r, size := utf8.DecodeRuneInString(rest)
		if r == utf8.RuneError {
			return nil, lineError(line, "text must be valid Unicode without U+FFFD")
		}
		next := token{line: line, spaced: spaced}
		spaced = false
		switch {
		case unicode.IsSpace(r):
			if r == '\n' {
				line++
			}
			spaced = true
			at += size
			continue
		case r == '#':
			if size = strings.IndexByte(rest, '\n'); size < 0 {
				size = len(rest)
			}
			spaced = true
			at += size
			continue
		case r == '"' || r == '`':
			next.kind, next.quoted = stringToken, r == '`'
			if next.quoted {
				next.kind = nameToken
			}
			if size = quotedLength(rest); size < 0 {
				return nil, lineError(line, "%c is never closed on its line", r)
			}
			if err := json.Unmarshal([]byte(asJSONString(rest[1:size-1])), &next.text); err != nil {
				return nil, lineError(line, "%s is not valid; escapes are those of JSON", rest[:size])
			}
			if next.quoted && next.text == "" {
				return nil, lineError(line, "a name cannot be empty")
			}
		case isNameStart(r), isSystemName(rest):
			next.kind = nameToken
			name := strings.TrimPrefix(rest, "$")
			size = len(rest) - len(name) + nameLength(name)
			next.text = rest[:size]
			next.joined = strings.Contains(next.text, "-")
		case r >= '0' && r <= '9':
			next.kind = numberToken
			size = len(rest) - len(strings.TrimLeft(rest, "0123456789"))
			next.text = rest[:size]
			if after := rest[size:]; len(after) > 1 && after[0] == '.' && after[1] >= '0' && after[1] <= '9' {
				return nil, lineError(line, `decimals are text: write them in quotes, such as "0.5"`)
			} else if r, _ := utf8.DecodeRuneInString(after); after != "" && isNamePart(r) {
				return nil, lineError(line, "%q is followed directly by %q", next.text, r)
			}
		default:
			next.kind = symbolToken
			size = 1
			if len(rest) > 1 && rest[1] == '=' && strings.ContainsRune("=!<>", r) {
				size = 2
			} else if !strings.ContainsRune("()[]{},:.=<>+-*/", r) {
				return nil, lineError(line, "unexpected %q", r)
			}
			next.text = rest[:size]
		}
		tokens = append(tokens, next)
		at += size
	}
	return append(tokens, token{kind: endToken, line: line, spaced: true}), nil
}

// nameLength includes hyphens that stand directly between two parts of a name.
func nameLength(rest string) int {
	for i, r := range rest {
		if isNamePart(r) {
			continue
		}
		if r == '-' {
			if after, _ := utf8.DecodeRuneInString(rest[i+1:]); isNamePart(after) {
				continue
			}
		}
		return i
	}
	return len(rest)
}

func quotedLength(rest string) int {
	for i := 1; i < len(rest) && rest[i] != '\n'; i++ {
		switch rest[i] {
		case '\\':
			i++
		case rest[0]:
			return i + 1
		}
	}
	return -1
}

// asJSONString quotes what stood between quotes or backticks.
func asJSONString(inside string) string {
	var out strings.Builder
	out.WriteByte('"')
	for i := 0; i < len(inside); i++ {
		switch inside[i] {
		case '\\':
			out.WriteByte('\\')
			i++
		case '"':
			out.WriteByte('\\')
		}
		if i < len(inside) {
			out.WriteByte(inside[i])
		}
	}
	out.WriteByte('"')
	return out.String()
}
