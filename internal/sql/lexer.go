// Package sql parses the SQL ursus answers (step 576, v0.10-scope.md §2): a query
// in DuckDB's dialect, the subset ursus's own operations can answer, as an AST the
// root package's binder turns into a LazyFrame. It reads text only: it knows no
// table, no column and no type of a value, and refuses by name what lies outside
// the subset it parses.
//
// The parser is bounded as every reader of the 0.8 hunt is: a query's length, its
// tokens and its nesting are capped, so text from anywhere parses in bounded time and
// memory or is refused.
package sql

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/advenn/ursus/internal/uerr"
)

// The bounds of a query.
const (
	MaxQueryBytes = 1 << 20 // a query's text
	MaxTokens     = 1 << 16 // its tokens
	MaxDepth      = 200     // its nesting: parentheses, subexpressions, CASE arms
)

// Pos is a place in a query: its line and column, counted from 1, the column in
// characters.
type Pos struct {
	Line, Col int
}

// Error is a refusal at a place in the query. Err is the uerr.Error saying what and
// why; its message begins with the place.
type Error struct {
	Pos Pos
	Err *uerr.Error
}

func (e *Error) Error() string { return e.Err.Error() }
func (e *Error) Unwrap() error { return e.Err }

// Errorf is an error of kind at p.
func Errorf(p Pos, kind uerr.Kind, format string, args ...any) *Error {
	return &Error{Pos: p, Err: uerr.New(kind, "sql", "line %d, column %d: %s", p.Line, p.Col, sprintf(format, args...))}
}

// Hint adds a hint to e.
func (e *Error) Hint(format string, args ...any) *Error {
	e.Err = e.Err.Hint(format, args...)
	return e
}

type tokKind uint8

const (
	tEOF    tokKind = iota
	tIdent          // an identifier or a keyword, as written
	tQIdent         // a "quoted" identifier, its quotes undone
	tInt            // an integer literal's digits
	tNum            // a decimal or float literal's text
	tString         // a 'string' literal, its quotes undone
	tParam          // ? or $n
	tOp             // an operator or punctuation
)

type token struct {
	kind tokKind
	text string
	pos  Pos
}

// is reports whether t is the keyword kw (upper case), which no quoted identifier is.
func (t token) is(kw string) bool { return t.kind == tIdent && strings.EqualFold(t.text, kw) }

// op reports whether t is the operator s.
func (t token) op(s string) bool { return t.kind == tOp && t.text == s }

// The operators, the longest first where one begins another.
var ops = []string{"::", "<=", ">=", "<>", "!=", "==", "||", "//", "**",
	"+", "-", "*", "/", "%", "=", "<", ">", "(", ")", ",", ".", ";", "^", "[", "]", ":", "?", "~", "!", "&", "|", "#", "@", "{", "}"}

// lex splits a query into its tokens, the last tEOF.
func lex(src string) ([]token, error) {
	if len(src) > MaxQueryBytes {
		return nil, Errorf(Pos{1, 1}, uerr.KindValue, "the query is %d bytes, more than the %d a query may have", len(src), MaxQueryBytes)
	}
	if !utf8.ValidString(src) {
		return nil, Errorf(Pos{1, 1}, uerr.KindValue, "the query is not valid UTF-8")
	}
	var out []token
	line, col := 1, 1
	i := 0
	advance := func(n int) {
		for _, r := range src[i : i+n] {
			if r == '\n' {
				line, col = line+1, 1
			} else {
				col++
			}
		}
		i += n
	}
	for {
		if len(out) > MaxTokens {
			return nil, Errorf(Pos{line, col}, uerr.KindValue, "the query has more than %d tokens", MaxTokens)
		}
		// Space and comments.
		for i < len(src) {
			switch {
			case src[i] == ' ' || src[i] == '\t' || src[i] == '\n' || src[i] == '\r' || src[i] == '\f':
				advance(1)
			case strings.HasPrefix(src[i:], "--"):
				n := strings.IndexByte(src[i:], '\n')
				if n < 0 {
					n = len(src) - i
				}
				advance(n)
			case strings.HasPrefix(src[i:], "/*"):
				// Block comments nest, as PostgreSQL's and DuckDB's do: /* a /* b */
				// c */ is one comment (the v0.10 audit's P1, step 583).
				depth, j := 1, i+2
				for depth > 0 && j < len(src) {
					switch {
					case strings.HasPrefix(src[j:], "/*"):
						depth, j = depth+1, j+2
					case strings.HasPrefix(src[j:], "*/"):
						depth, j = depth-1, j+2
					default:
						j++
					}
				}
				if depth > 0 {
					return nil, Errorf(Pos{line, col}, uerr.KindValue, "a comment begun here is not closed with */")
				}
				advance(j - i)
			default:
				goto token
			}
		}
	token:
		p := Pos{line, col}
		if i >= len(src) {
			return append(out, token{kind: tEOF, pos: p}), nil
		}
		c := src[i]
		r, size := utf8.DecodeRuneInString(src[i:])
		switch {
		case c == '"':
			var sb strings.Builder
			j := i + 1
			for {
				k := strings.IndexByte(src[j:], '"')
				if k < 0 {
					return nil, Errorf(p, uerr.KindValue, "a quoted identifier begun here is not closed")
				}
				sb.WriteString(src[j : j+k])
				j += k + 1
				if j < len(src) && src[j] == '"' {
					sb.WriteByte('"')
					j++
					continue
				}
				break
			}
			if sb.Len() == 0 {
				return nil, Errorf(p, uerr.KindValue, "a quoted identifier is empty")
			}
			out = append(out, token{kind: tQIdent, text: sb.String(), pos: p})
			advance(j - i)
		case c == '\'':
			var sb strings.Builder
			j := i + 1
			for {
				k := strings.IndexByte(src[j:], '\'')
				if k < 0 {
					return nil, Errorf(p, uerr.KindValue, "a string begun here is not closed")
				}
				sb.WriteString(src[j : j+k])
				j += k + 1
				if j < len(src) && src[j] == '\'' {
					sb.WriteByte('\'')
					j++
					continue
				}
				break
			}
			out = append(out, token{kind: tString, text: sb.String(), pos: p})
			advance(j - i)
		case isDigit(c) || (c == '.' && i+1 < len(src) && isDigit(src[i+1])):
			j := i
			for j < len(src) && isDigit(src[j]) {
				j++
			}
			kind := tInt
			if j < len(src) && src[j] == '.' {
				kind = tNum
				j++
				for j < len(src) && isDigit(src[j]) {
					j++
				}
			}
			if j < len(src) && (src[j] == 'e' || src[j] == 'E') {
				k := j + 1
				if k < len(src) && (src[k] == '+' || src[k] == '-') {
					k++
				}
				if k < len(src) && isDigit(src[k]) {
					for k < len(src) && isDigit(src[k]) {
						k++
					}
					kind, j = tNum, k
				}
			}
			if j < len(src) && isIdentRune(rune(src[j])) {
				return nil, Errorf(p, uerr.KindValue, "%q is no number", src[i:j+1])
			}
			out = append(out, token{kind: kind, text: src[i:j], pos: p})
			advance(j - i)
		case c == '$' && i+1 < len(src) && isDigit(src[i+1]):
			j := i + 1
			for j < len(src) && isDigit(src[j]) {
				j++
			}
			out = append(out, token{kind: tParam, text: src[i:j], pos: p})
			advance(j - i)
		case c == '?':
			out = append(out, token{kind: tParam, text: "?", pos: p})
			advance(1)
		case unicode.IsLetter(r) || c == '_':
			j := i + size
			for j < len(src) {
				r2, s2 := utf8.DecodeRuneInString(src[j:])
				if !isIdentRune(r2) {
					break
				}
				j += s2
			}
			out = append(out, token{kind: tIdent, text: src[i:j], pos: p})
			advance(j - i)
		default:
			matched := false
			for _, o := range ops {
				if strings.HasPrefix(src[i:], o) {
					out = append(out, token{kind: tOp, text: o, pos: p})
					advance(len(o))
					matched = true
					break
				}
			}
			if !matched {
				return nil, Errorf(p, uerr.KindValue, "%q is no part of SQL", r)
			}
		}
	}
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

func isIdentRune(r rune) bool {
	return r == '_' || r == '$' || unicode.IsLetter(r) || unicode.IsDigit(r)
}
