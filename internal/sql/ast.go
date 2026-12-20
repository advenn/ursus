package sql

import "fmt"

func sprintf(format string, args ...any) string {
	if len(args) == 0 {
		return format
	}
	return fmt.Sprintf(format, args...)
}

// Node is a part of a query, at its place.
type Node interface {
	At() Pos
}

// Query is a whole query: its WITH, its SELECT or set operation, its order, its
// limit.
type Query struct {
	P       Pos
	With    []*CTE
	Body    *Select // nil where Set is not
	Set     *SetOp
	OrderBy []*OrderItem
	// OrderAll is ORDER BY ALL, its direction and nulls in its one item (Expr nil).
	OrderAll *OrderItem
	Limit    Expr // nil where none
	Offset   Expr // nil where none
}

// Select is one SELECT … FROM … WHERE … GROUP BY … HAVING.
type Select struct {
	P          Pos
	Distinct   bool
	Items      []*SelectItem
	From       []FromItem // FROM's items, comma-separated
	Where      Expr
	GroupBy    []Expr
	GroupByAll bool
	Having     Expr
	Qualify    Expr
}

// SelectItem is an expression of the select list, or a star.
type SelectItem struct {
	P     Pos
	Expr  Expr   // nil for a star
	Alias *Ident // nil where none
	Star  *Star
}

// Star is *, or t.*, with its EXCLUDE and REPLACE lists.
type Star struct {
	P       Pos
	Table   *Ident // t of t.*, nil for *
	Exclude []*Ident
	Replace []*SelectItem // each an expression and its alias, the column it replaces
}

// OrderItem is an expression of ORDER BY, its direction and where its nulls go.
type OrderItem struct {
	P          Pos
	Expr       Expr
	Desc       bool
	Asc        bool  // ASC was written, which DuckDB prints in a name
	NullsFirst *bool // nil: DuckDB's default, last
}

// SetOp is l UNION [ALL] r, l INTERSECT r or l EXCEPT r; each side a Query without
// ORDER BY or LIMIT.
type SetOp struct {
	P           Pos
	Op          string // UNION, INTERSECT, EXCEPT
	All         bool
	Left, Right *Query
}

// Window is OVER (PARTITION BY … ORDER BY …).
type Window struct {
	P         Pos
	Partition []Expr
	Order     []*OrderItem
}

func (n *SetOp) At() Pos  { return n.P }
func (n *Window) At() Pos { return n.P }

// FromItem is an item of FROM: a table, a subquery, or a join of two.
type FromItem interface {
	Node
	fromItem()
}

// TableName is a table named in FROM, its alias, and its columns' aliases.
type TableName struct {
	P       Pos
	Name    *Ident
	Alias   *Ident
	Columns []*Ident
}

// Subquery is a query in FROM, its alias, and its columns' aliases.
type Subquery struct {
	P       Pos
	Query   *Query
	Alias   *Ident
	Columns []*Ident
}

// Join is two items of FROM joined: Kind is INNER, LEFT, RIGHT, FULL or CROSS; On
// or Using its condition.
type Join struct {
	P           Pos
	Kind        string
	Left, Right FromItem
	On          Expr
	Using       []*Ident
}

// CTE is a common table expression of WITH: a name, its columns' aliases, a query.
type CTE struct {
	P       Pos
	Name    *Ident
	Columns []*Ident
	Query   *Query
}

func (*TableName) fromItem() {}
func (*Subquery) fromItem()  {}
func (*Join) fromItem()      {}
func (n *Subquery) At() Pos  { return n.P }
func (n *Join) At() Pos      { return n.P }
func (n *CTE) At() Pos       { return n.P }

// Ident is an identifier, as written; Quoted where it was "quoted".
type Ident struct {
	P      Pos
	Name   string
	Quoted bool
}

func (n *Query) At() Pos      { return n.P }
func (n *Select) At() Pos     { return n.P }
func (n *SelectItem) At() Pos { return n.P }
func (n *Star) At() Pos       { return n.P }
func (n *OrderItem) At() Pos  { return n.P }
func (n *TableName) At() Pos  { return n.P }
func (n *Ident) At() Pos      { return n.P }

// Expr is an expression.
type Expr interface {
	Node
	expr()
}

// ColumnRef is a column, a or t.a.
type ColumnRef struct {
	P     Pos
	Parts []*Ident
}

// IntLit is an integer literal's digits.
type IntLit struct {
	P    Pos
	Text string
}

// NumLit is a literal with a point or an exponent: 0.05, 1e3.
type NumLit struct {
	P    Pos
	Text string
}

// StringLit is a 'string'.
type StringLit struct {
	P     Pos
	Value string
}

// BoolLit is TRUE or FALSE.
type BoolLit struct {
	P     Pos
	Value bool
}

// NullLit is NULL.
type NullLit struct {
	P Pos
}

// TypedLit is a type and a string: DATE '1998-12-01'.
type TypedLit struct {
	P     Pos
	Type  *TypeName
	Value string
}

// Param is ? or $n; Index is its argument's, from 0.
type Param struct {
	P     Pos
	Index int
}

// Unary is -x, +x or NOT x.
type Unary struct {
	P  Pos
	Op string // "-", "+", "NOT"
	X  Expr
}

// Binary is l op r: arithmetic, a comparison, AND, OR, ||.
type Binary struct {
	P    Pos
	Op   string // as DuckDB names it: "+", "=", "!=", "AND", "||", "//", "^", …
	L, R Expr
}

// IsNull is x IS [NOT] NULL.
type IsNull struct {
	P   Pos
	X   Expr
	Not bool
}

// IsDistinct is l IS [NOT] DISTINCT FROM r.
type IsDistinct struct {
	P    Pos
	L, R Expr
	Not  bool
}

// Between is x [NOT] BETWEEN lo AND hi.
type Between struct {
	P         Pos
	X, Lo, Hi Expr
	Not       bool
}

// InList is x [NOT] IN (a, b, …).
type InList struct {
	P    Pos
	X    Expr
	List []Expr
	Not  bool
}

// Like is x [NOT] LIKE pattern, or ILIKE.
type Like struct {
	P          Pos
	X, Pattern Expr
	Not, ILike bool
}

// Extract is EXTRACT(field FROM x); Field is lower case.
type Extract struct {
	P     Pos
	Field string
	X     Expr
}

// ScalarSub is a subquery as a value: (SELECT …).
type ScalarSub struct {
	P     Pos
	Query *Query
}

// Exists is EXISTS (SELECT …); NOT EXISTS is a Unary NOT of it.
type Exists struct {
	P     Pos
	Query *Query
}

// InSubquery is x [NOT] IN (SELECT …).
type InSubquery struct {
	P     Pos
	X     Expr
	Query *Query
	Not   bool
}

// Case is CASE [operand] WHEN … THEN … [ELSE …] END.
type Case struct {
	P       Pos
	Operand Expr // nil for a searched CASE
	Whens   []*When
	Else    Expr // nil where none
}

// When is one WHEN … THEN … of a CASE.
type When struct {
	Cond, Then Expr
}

// Cast is CAST(x AS t), TRY_CAST(x AS t) or x::t.
type Cast struct {
	P    Pos
	X    Expr
	Type *TypeName
	Try  bool
}

// Func is a function's call: name(args), count(*), count(DISTINCT x), and an
// aggregate's FILTER (WHERE …).
type Func struct {
	P        Pos
	Name     string // lower case
	Args     []Expr
	Star     bool
	Distinct bool
	Filter   Expr
	Over     *Window // nil for a plain call
}

// TypeName is a type: Name is DuckDB's (upper case), Params its parameters. Written
// is its name as written, and Builtin whether PostgreSQL's grammar knows it as a
// type of its own (INTEGER, DOUBLE PRECISION, VARCHAR), which DuckDB prints by its
// own name; another (DATE, DOUBLE, HUGEINT) it prints as written.
type TypeName struct {
	P       Pos
	Name    string
	Params  []int
	Written string
	Builtin bool
}

func (n *ColumnRef) At() Pos  { return n.P }
func (n *IntLit) At() Pos     { return n.P }
func (n *NumLit) At() Pos     { return n.P }
func (n *StringLit) At() Pos  { return n.P }
func (n *BoolLit) At() Pos    { return n.P }
func (n *NullLit) At() Pos    { return n.P }
func (n *TypedLit) At() Pos   { return n.P }
func (n *Param) At() Pos      { return n.P }
func (n *Unary) At() Pos      { return n.P }
func (n *Binary) At() Pos     { return n.P }
func (n *IsNull) At() Pos     { return n.P }
func (n *IsDistinct) At() Pos { return n.P }
func (n *Between) At() Pos    { return n.P }
func (n *InList) At() Pos     { return n.P }
func (n *Case) At() Pos       { return n.P }
func (n *Like) At() Pos       { return n.P }
func (n *ScalarSub) At() Pos  { return n.P }
func (n *Exists) At() Pos     { return n.P }
func (n *InSubquery) At() Pos { return n.P }
func (n *Extract) At() Pos    { return n.P }
func (n *Cast) At() Pos       { return n.P }
func (n *Func) At() Pos       { return n.P }
func (n *TypeName) At() Pos   { return n.P }

func (*ColumnRef) expr()  {}
func (*IntLit) expr()     {}
func (*NumLit) expr()     {}
func (*StringLit) expr()  {}
func (*BoolLit) expr()    {}
func (*NullLit) expr()    {}
func (*TypedLit) expr()   {}
func (*Param) expr()      {}
func (*Unary) expr()      {}
func (*Binary) expr()     {}
func (*IsNull) expr()     {}
func (*IsDistinct) expr() {}
func (*Between) expr()    {}
func (*InList) expr()     {}
func (*Case) expr()       {}
func (*Like) expr()       {}
func (*ScalarSub) expr()  {}
func (*Exists) expr()     {}
func (*InSubquery) expr() {}
func (*Extract) expr()    {}
func (*Cast) expr()       {}
func (*Func) expr()       {}

// Children is e's direct subexpressions, FILTER's among them.
func Children(e Expr) []Expr {
	switch n := e.(type) {
	case *Unary:
		return []Expr{n.X}
	case *Binary:
		return []Expr{n.L, n.R}
	case *IsNull:
		return []Expr{n.X}
	case *IsDistinct:
		return []Expr{n.L, n.R}
	case *Between:
		return []Expr{n.X, n.Lo, n.Hi}
	case *InList:
		return append([]Expr{n.X}, n.List...)
	case *Case:
		var out []Expr
		if n.Operand != nil {
			out = append(out, n.Operand)
		}
		for _, w := range n.Whens {
			out = append(out, w.Cond, w.Then)
		}
		if n.Else != nil {
			out = append(out, n.Else)
		}
		return out
	case *Cast:
		return []Expr{n.X}
	case *Like:
		return []Expr{n.X, n.Pattern}
	case *InSubquery:
		return []Expr{n.X} // a subquery's own expressions are not its parent's
	case *Extract:
		return []Expr{n.X}
	case *Func:
		out := append([]Expr(nil), n.Args...)
		if n.Filter != nil {
			out = append(out, n.Filter)
		}
		if n.Over != nil {
			out = append(out, n.Over.Partition...)
			for _, o := range n.Over.Order {
				out = append(out, o.Expr)
			}
		}
		return out
	}
	return nil
}
