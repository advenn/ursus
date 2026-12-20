package sql

import (
	"strconv"
	"strings"
)

// Name is the name DuckDB gives the result column of an unaliased expression: the
// expression printed as DuckDB prints its parse tree (ParsedExpression::ToString),
// every operator in parentheses. A column is named by its last part as written.
func Name(e Expr) string {
	if c, ok := e.(*ColumnRef); ok {
		return c.Parts[len(c.Parts)-1].Name
	}
	var sb strings.Builder
	printTo(&sb, e, nil)
	return sb.String()
}

// String is e printed as Name prints it, a column with its every part.
func String(e Expr) string { return Format(e, nil) }

// Format is e printed as String prints it, each column as col gives it where col
// is not nil: a binder's canonical text of an expression, its columns resolved.
func Format(e Expr, col func(*ColumnRef) string) string {
	var sb strings.Builder
	printTo(&sb, e, col)
	return sb.String()
}

func printTo(sb *strings.Builder, e Expr, col func(*ColumnRef) string) {
	switch n := e.(type) {
	case *ColumnRef:
		if col != nil {
			sb.WriteString(col(n))
			return
		}
		for i, p := range n.Parts {
			if i > 0 {
				sb.WriteByte('.')
			}
			sb.WriteString(quoteIdent(p.Name))
		}
	case *IntLit:
		sb.WriteString(intText(n.Text))
	case *NumLit:
		sb.WriteString(numText(n.Text))
	case *StringLit:
		sb.WriteString(quoteString(n.Value))
	case *BoolLit:
		// DuckDB reads TRUE as the string 't' cast to a BOOLEAN.
		if n.Value {
			sb.WriteString("CAST('t' AS BOOLEAN)")
		} else {
			sb.WriteString("CAST('f' AS BOOLEAN)")
		}
	case *NullLit:
		sb.WriteString("NULL")
	case *TypedLit:
		sb.WriteString("CAST(")
		sb.WriteString(quoteString(n.Value))
		sb.WriteString(" AS ")
		sb.WriteString(TypeString(n.Type))
		sb.WriteString(")")
	case *Param:
		sb.WriteString("$" + strconv.Itoa(n.Index+1))
	case *Unary:
		if b, ok := n.X.(*Binary); ok && n.Op == "NOT" && negated[b.Op] != "" {
			// DuckDB turns NOT of a comparison into the comparison's negation.
			printTo(sb, &Binary{P: b.P, Op: negated[b.Op], L: b.L, R: b.R}, col)
			return
		}
		switch {
		case n.Op == "NOT":
			sb.WriteString("(NOT ")
			printTo(sb, n.X, col)
			sb.WriteString(")")
		case n.Op == "-" && isNumber(n.X):
			// DuckDB folds a negated number into the constant.
			sb.WriteString("-")
			printTo(sb, n.X, col)
		default:
			sb.WriteString(n.Op + "(")
			printTo(sb, n.X, col)
			sb.WriteString(")")
		}
	case *Binary:
		if n.Op == "AND" || n.Op == "OR" {
			// DuckDB flattens a chain of one conjunction into one node.
			sb.WriteString("(")
			for i, x := range flatten(n, n.Op) {
				if i > 0 {
					sb.WriteString(" " + n.Op + " ")
				}
				printTo(sb, x, col)
			}
			sb.WriteString(")")
			return
		}
		sb.WriteString("(")
		printTo(sb, n.L, col)
		sb.WriteString(" " + n.Op + " ")
		printTo(sb, n.R, col)
		sb.WriteString(")")
	case *IsNull:
		sb.WriteString("(")
		printTo(sb, n.X, col)
		if n.Not {
			sb.WriteString(" IS NOT NULL)")
		} else {
			sb.WriteString(" IS NULL)")
		}
	case *IsDistinct:
		sb.WriteString("(")
		printTo(sb, n.L, col)
		if n.Not {
			sb.WriteString(" IS NOT DISTINCT FROM ")
		} else {
			sb.WriteString(" IS DISTINCT FROM ")
		}
		printTo(sb, n.R, col)
		sb.WriteString(")")
	case *Between:
		if n.Not {
			sb.WriteString("(NOT ")
		}
		sb.WriteString("(")
		printTo(sb, n.X, col)
		sb.WriteString(" BETWEEN ")
		printTo(sb, n.Lo, col)
		sb.WriteString(" AND ")
		printTo(sb, n.Hi, col)
		sb.WriteString(")")
		if n.Not {
			sb.WriteString(")")
		}
	case *InList:
		sb.WriteString("(")
		printTo(sb, n.X, col)
		if n.Not {
			sb.WriteString(" NOT IN (")
		} else {
			sb.WriteString(" IN (")
		}
		for i, x := range n.List {
			if i > 0 {
				sb.WriteString(", ")
			}
			printTo(sb, x, col)
		}
		sb.WriteString("))")
	case *Case:
		sb.WriteString("CASE ")
		for _, w := range n.Whens {
			sb.WriteString(" WHEN (")
			if n.Operand != nil {
				printTo(sb, &Binary{Op: "=", L: n.Operand, R: w.Cond}, col)
			} else {
				printTo(sb, w.Cond, col)
			}
			sb.WriteString(") THEN (")
			printTo(sb, w.Then, col)
			sb.WriteString(")")
		}
		sb.WriteString(" ELSE ")
		if n.Else != nil {
			printTo(sb, n.Else, col)
		} else {
			sb.WriteString("NULL")
		}
		sb.WriteString(" END")
	case *ScalarSub:
		sb.WriteString("(")
		sb.WriteString(QueryString(n.Query))
		sb.WriteString(")")
	case *Exists:
		sb.WriteString("EXISTS(")
		sb.WriteString(QueryString(n.Query))
		sb.WriteString(")")
	case *InSubquery:
		sb.WriteString("(")
		printTo(sb, n.X, col)
		if n.Not {
			sb.WriteString(" NOT")
		}
		sb.WriteString(" IN (")
		sb.WriteString(QueryString(n.Query))
		sb.WriteString("))")
	case *Like:
		op := "~~"
		if n.ILike {
			op += "*"
		}
		if n.Not {
			op = "!" + op
		}
		printTo(sb, &Binary{Op: op, L: n.X, R: n.Pattern}, col)
	case *Extract:
		// DuckDB reads EXTRACT(year FROM d) as the system's date_part('year', d).
		sb.WriteString("main.")
		printTo(sb, &Func{Name: "date_part", Args: []Expr{&StringLit{Value: n.Field}, n.X}}, col)
	case *Cast:
		if n.Try {
			sb.WriteString("TRY_CAST(")
		} else {
			sb.WriteString("CAST(")
		}
		printTo(sb, n.X, col)
		sb.WriteString(" AS ")
		sb.WriteString(TypeString(n.Type))
		sb.WriteString(")")
	case *Func:
		switch {
		case n.Star && n.Name == "count" && n.Over != nil:
			sb.WriteString("count()") // DuckDB's window keeps count's own name
		case n.Star && n.Name == "count":
			sb.WriteString("count_star()")
		default:
			name := n.Name
			switch {
			case name == "coalesce":
				name = "COALESCE" // an operator of DuckDB's, not a function
			case name == "substring":
				// The grammar reads every SUBSTRING( as the system's function.
				name = `main."substring"`
			case keywordFuncs[name]:
				name = `"` + name + `"` // a keyword of the grammar, quoted
			}
			sb.WriteString(name)
			sb.WriteString("(")
			if n.Distinct {
				sb.WriteString("DISTINCT ")
			}
			if n.Star {
				sb.WriteString("*")
			}
			for i, x := range n.Args {
				if i > 0 {
					sb.WriteString(", ")
				}
				printTo(sb, x, col)
			}
			sb.WriteString(")")
		}
		if n.Filter != nil {
			sb.WriteString(" FILTER (WHERE ")
			printTo(sb, n.Filter, col)
			sb.WriteString(")")
		}
		if w := n.Over; w != nil {
			sb.WriteString(" OVER (")
			for i, p := range w.Partition {
				if i == 0 {
					sb.WriteString("PARTITION BY ")
				} else {
					sb.WriteString(", ")
				}
				printTo(sb, p, col)
			}
			for i, o := range w.Order {
				switch {
				case i > 0:
					sb.WriteString(", ")
				case len(w.Partition) > 0:
					sb.WriteString(" ORDER BY ")
				default:
					sb.WriteString("ORDER BY ")
				}
				printTo(sb, o.Expr, col)
				if o.Desc {
					sb.WriteString(" DESC")
				}
				if o.NullsFirst != nil {
					if *o.NullsFirst {
						sb.WriteString(" NULLS FIRST")
					} else {
						sb.WriteString(" NULLS LAST")
					}
				}
			}
			sb.WriteString(")")
		}
	}
}

// flatten is the operands of a chain of op, left to right.
func flatten(e Expr, op string) []Expr {
	if b, ok := e.(*Binary); ok && b.Op == op {
		return append(flatten(b.L, op), flatten(b.R, op)...)
	}
	return []Expr{e}
}

func isNumber(e Expr) bool {
	switch e.(type) {
	case *IntLit, *NumLit:
		return true
	}
	return false
}

// keywordFuncs are the functions whose names are keywords of PostgreSQL's grammar,
// which DuckDB quotes when it prints them.
var keywordFuncs = map[string]bool{"nullif": true, "greatest": true, "least": true, "left": true, "right": true,
	"year": true, "month": true, "day": true, "hour": true, "minute": true, "second": true}

// negated is each comparison's negation.
var negated = map[string]string{"=": "!=", "!=": "=", "<": ">=", ">=": "<", ">": "<=", "<=": ">"}

// TypeString is a type as DuckDB prints it in a name: a type of PostgreSQL's grammar
// by DuckDB's name, DECIMAL(15,2), VARCHAR; another as written, quoted where a name
// would be ("DATE", "DOUBLE").
func TypeString(t *TypeName) string {
	if !t.Builtin && t.Written != "" {
		// DuckDB prints a type its grammar does not know by its own name, quoted,
		// however it was written: ::double is CAST(x AS "DOUBLE").
		return `"` + t.Name + `"`
	}
	if t.Name == "FLOAT" && len(t.Params) == 1 {
		// FLOAT(p) is DuckDB's FLOAT to 24 bits, and past them a DOUBLE, which it
		// prints quoted as a type its grammar does not name (the v0.10 audit's E11).
		if t.Params[0] > 24 {
			return `"DOUBLE"`
		}
		return "FLOAT"
	}
	if len(t.Params) == 0 {
		return t.Name
	}
	parts := make([]string, len(t.Params))
	for i, p := range t.Params {
		parts[i] = strconv.Itoa(p)
	}
	return t.Name + "(" + strings.Join(parts, ",") + ")"
}

// intText is an integer literal as DuckDB prints its value: no leading zeros.
func intText(s string) string {
	t := strings.TrimLeft(s, "0")
	if t == "" {
		return "0"
	}
	return t
}

// numText is a literal with a point or an exponent as DuckDB prints its value: a
// DECIMAL's digits as written, its integer part's leading zeros dropped; a DOUBLE's
// shortest text, with ".0" where it has no point.
func numText(s string) string {
	if strings.ContainsAny(s, "eE") {
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return s
		}
		t := strconv.FormatFloat(f, 'f', -1, 64)
		if !strings.Contains(t, ".") {
			t += ".0"
		}
		return t
	}
	ip, fp, _ := strings.Cut(s, ".")
	return intText(ip) + "." + fp
}

// quoteString is s as a SQL string literal.
func quoteString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// quoteIdent is a name as DuckDB writes it: quoted where it is not a plain
// identifier of lower case, or is a reserved word.
func quoteIdent(s string) string {
	plain := s != ""
	for i, r := range s {
		if !(r == '_' || r >= 'a' && r <= 'z' || i > 0 && r >= '0' && r <= '9') {
			plain = false
			break
		}
	}
	if plain && !reserved[strings.ToUpper(s)] {
		return s
	}
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// QueryString is q as text: its clauses in order, each expression as String gives
// it. It names a subquery, not to be run.
func QueryString(q *Query) string {
	var sb strings.Builder
	if len(q.With) > 0 {
		sb.WriteString("WITH ")
		for i, c := range q.With {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(quoteIdent(c.Name.Name) + " AS (" + QueryString(c.Query) + ")")
		}
		sb.WriteString(" ")
	}
	if q.Set != nil {
		sb.WriteString(QueryString(q.Set.Left) + " " + q.Set.Op + " ")
		if q.Set.All {
			sb.WriteString("ALL ")
		}
		sb.WriteString(QueryString(q.Set.Right))
		return sb.String()
	}
	s := q.Body
	sb.WriteString("SELECT ")
	if s.Distinct {
		sb.WriteString("DISTINCT ")
	}
	for i, it := range s.Items {
		if i > 0 {
			sb.WriteString(", ")
		}
		switch {
		case it.Star != nil && it.Star.Table != nil:
			sb.WriteString(quoteIdent(it.Star.Table.Name) + ".*")
		case it.Star != nil:
			sb.WriteString("*")
		default:
			sb.WriteString(String(it.Expr))
			if it.Alias != nil {
				sb.WriteString(" AS " + quoteIdent(it.Alias.Name))
			}
		}
	}
	if len(s.From) > 0 {
		sb.WriteString(" FROM ")
		for i, it := range s.From {
			if i > 0 {
				sb.WriteString(", ")
			}
			fromText(&sb, it)
		}
	}
	if s.Where != nil {
		sb.WriteString(" WHERE " + String(s.Where))
	}
	for i, g := range s.GroupBy {
		if i == 0 {
			sb.WriteString(" GROUP BY ")
		} else {
			sb.WriteString(", ")
		}
		sb.WriteString(String(g))
	}
	if s.Having != nil {
		sb.WriteString(" HAVING " + String(s.Having))
	}
	for i, o := range q.OrderBy {
		if i == 0 {
			sb.WriteString(" ORDER BY ")
		} else {
			sb.WriteString(", ")
		}
		sb.WriteString(String(o.Expr))
		if o.Desc {
			sb.WriteString(" DESC")
		}
	}
	if q.Limit != nil {
		sb.WriteString(" LIMIT " + String(q.Limit))
	}
	if q.Offset != nil {
		sb.WriteString(" OFFSET " + String(q.Offset))
	}
	return sb.String()
}

func fromText(sb *strings.Builder, it FromItem) {
	switch n := it.(type) {
	case *TableName:
		sb.WriteString(quoteIdent(n.Name.Name))
		if n.Alias != nil {
			sb.WriteString(" AS " + quoteIdent(n.Alias.Name))
		}
	case *Subquery:
		sb.WriteString("(" + QueryString(n.Query) + ")")
		if n.Alias != nil {
			sb.WriteString(" AS " + quoteIdent(n.Alias.Name))
		}
	case *Join:
		fromText(sb, n.Left)
		sb.WriteString(" " + n.Kind + " JOIN ")
		fromText(sb, n.Right)
		if n.On != nil {
			sb.WriteString(" ON " + String(n.On))
		}
	}
}
