package parquet

import (
	"strings"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/data"
	"github.com/advenn/ursus/internal/uerr"
)

// Nested columns at any depth (step 556, P1 of context_files/v0.9-scope.md).
//
// listCol reads a List of a primitive and structCol a Struct of primitive fields, and
// they stay: they are the shapes most files hold, and each has its fast path. Every
// other nesting a Parquet schema can describe — a list of lists, a list of structs, a
// struct holding a list or a struct, at any depth the footer walk allows — is read
// here, by deepCol, from the leaves' levels alone, as Dremel's encoding defines them.
//
// # One rule for every node
//
// Each leaf holds one level pair (definition, repetition) per slot it was written at,
// and every node above the leaf can be told from the levels of any one leaf under it:
//
//   - A node's values begin at the levels whose definition level is at least the
//     level of its innermost repeated ancestor, so that the enclosing list is not
//     empty or null there, and whose repetition level is at most that ancestor's, so
//     that the level does not repeat something deeper inside the node. That pair is
//     the node's slot.
//   - A value is null where the definition level is below the node's own: the count
//     of non-required nodes from the root down to it.
//   - A List's elements are its element node's values, and its offsets count them
//     between one of its own values and the next.
//
// A Struct's fields are each read from their own leaves, so the rule is applied to
// each subtree with its own first leaf, and the counts the subtrees arrive at are
// checked to agree after every read: a file whose leaves disagree is refused, not
// read as rows of different lengths.
//
// # The layouts
//
// The standard three-level LIST, and the legacy forms Parquet's LogicalTypes.md keeps
// for old files, as pyarrow reads them: a repeated primitive, or a repeated group of
// several fields or named "array" or ending in "_tuple", is itself the element, and a
// required one; a repeated field outside a LIST is a required list of required
// elements of its own type.
//
// A MAP (step 558, P2) is a list whose repeated group, key_value, is its element: a
// Struct of the key and the value, required, as a two-level list's group of several
// fields is. So it reads as a List of that Struct, as Polars reads it, ursus having no
// Map type. The legacy MAP_KEY_VALUE annotation, on the outer group or on the
// repeated one, is a MAP's as well: arrow-go gives both the MAP logical type.

// lv is the definition and repetition levels of a node: the counts of the
// non-required and of the repeated nodes from the root down to it, it included.
type lv struct{ def, rep int16 }

// child is the levels of n, a child of the node at p.
func (p lv) child(n schema.Node) lv {
	switch n.RepetitionType() {
	case parquet.Repetitions.Optional:
		p.def++
	case parquet.Repetitions.Repeated:
		p.def++
		p.rep++
	}
	return p
}

type shapeKind uint8

const (
	shapeLeaf shapeKind = iota
	shapeStruct
	shapeList
)

// shape is one node of a nested column as deepCol reads it: a Struct, a List or a
// leaf, with the levels the rule above needs. It is the file's, built from its footer
// once, and read by every reader of the file at once, so it is never written after.
type shape struct {
	kind shapeKind
	dt   dtype.DataType

	// slot is the levels a value of the node begins at: a definition level at least
	// slot.def and a repetition level at most slot.rep.
	slot lv
	// present is the definition level at and above which a value is not null.
	present int16
	// first is the index, in the column's leaves, of the first leaf under the node:
	// the one whose levels it is read from.
	first int
	// kids are a Struct's fields, in order, or a List's element.
	kids []*shape

	maxDef, maxRep int16 // a leaf's column's
}

// deepShape is the shape of n, a top-level field of type dt, and the leaf columns
// under it, in schema order; ok is false for a node it cannot read, which is then
// refused by name as before.
func deepShape(sc *schema.Schema, n schema.Node, dt dtype.DataType) (*shape, []int, bool) {
	b := &shaper{sc: sc}
	s, ok := b.value(n, dt, lv{}, lv{})
	if !ok {
		return nil, nil, false
	}
	return s, b.leaves, true
}

type shaper struct {
	sc     *schema.Schema
	leaves []int
}

// value is the shape of node n, of type dt, whose parent is at the levels parent and
// whose values are slotted at slot.
func (b *shaper) value(n schema.Node, dt dtype.DataType, parent, slot lv) (*shape, bool) {
	at := parent.child(n)
	if n.RepetitionType() == parquet.Repetitions.Repeated {
		// A repeated field outside a LIST: a list, present wherever its parent is, of
		// required elements of the field's own type.
		return b.list(dt, parent.def, n, at, slot, true)
	}
	if g, ok := n.(*schema.GroupNode); ok {
		switch g.LogicalType().(type) {
		case schema.ListLogicalType:
			if g.NumFields() != 1 || g.Field(0).RepetitionType() != parquet.Repetitions.Repeated {
				return nil, false
			}
			r := g.Field(0)
			return b.list(dt, at.def, r, at.child(r), slot, twoLevel(r))
		case schema.MapLogicalType:
			if g.NumFields() != 1 || g.Field(0).RepetitionType() != parquet.Repetitions.Repeated {
				return nil, false
			}
			r, ok := g.Field(0).(*schema.GroupNode)
			if !ok {
				return nil, false
			}
			return b.list(dt, at.def, r, at.child(r), slot, true)
		}
		return b.group(g, dt, at, slot)
	}
	return b.leaf(n, dt, at, slot)
}

// list is the shape of a List of type dt, present at the definition level present,
// whose repeated node r is at the levels rAt. element says r is itself the element,
// which is then required; otherwise its one field is.
func (b *shaper) list(dt dtype.DataType, present int16, r schema.Node, rAt, slot lv,
	element bool) (*shape, bool) {
	if !dt.IsListLike() {
		return nil, false
	}
	s := &shape{kind: shapeList, dt: dt, slot: slot, present: present, first: len(b.leaves)}
	var e *shape
	var ok bool
	switch g, isGroup := r.(*schema.GroupNode); {
	case element && isGroup:
		e, ok = b.group(g, dt.Inner(), rAt, rAt)
	case element:
		e, ok = b.leaf(r, dt.Inner(), rAt, rAt)
	default:
		e, ok = b.value(g.Field(0), dt.Inner(), rAt, rAt)
	}
	if !ok {
		return nil, false
	}
	s.kids = []*shape{e}
	return s, true
}

// group is the shape of a Struct of type dt, the group g at the levels at.
func (b *shaper) group(g *schema.GroupNode, dt dtype.DataType, at, slot lv) (*shape, bool) {
	fs := dt.Fields()
	if dt.ID() != dtype.TypeStruct || g.NumFields() == 0 || g.NumFields() != len(fs) {
		return nil, false
	}
	s := &shape{kind: shapeStruct, dt: dt, slot: slot, present: at.def, first: len(b.leaves)}
	for i := range g.NumFields() {
		f, ok := b.value(g.Field(i), fs[i].Type, at, slot)
		if !ok {
			return nil, false
		}
		s.kids = append(s.kids, f)
	}
	return s, true
}

// leaf is the shape of the primitive n, of type dt, at the levels at. The levels the
// walk counted are the ones arrow-go gives the column, or the walk is wrong about the
// schema and declines.
func (b *shaper) leaf(n schema.Node, dt dtype.DataType, at, slot lv) (*shape, bool) {
	ci := b.sc.ColumnIndexByNode(n)
	if ci < 0 || !readableElem(dt) {
		return nil, false
	}
	c := b.sc.Column(ci)
	if _, err := leafType(c); err != nil {
		return nil, false
	}
	if c.MaxDefinitionLevel() != at.def || c.MaxRepetitionLevel() != at.rep || slot.rep != at.rep {
		return nil, false
	}
	s := &shape{kind: shapeLeaf, dt: dt, slot: slot, present: at.def, first: len(b.leaves),
		maxDef: at.def, maxRep: at.rep}
	b.leaves = append(b.leaves, ci)
	return s, true
}

// twoLevel reports whether r, the repeated field of a LIST, is itself the list's
// element, by the backward-compatibility rules of Parquet's LogicalTypes.md as pyarrow
// applies them: a primitive, or a group of other than one field, or one named "array"
// or ending in "_tuple". Otherwise r is the standard layout's repeated group, and its
// one field is the element.
func twoLevel(r schema.Node) bool {
	g, ok := r.(*schema.GroupNode)
	return !ok || g.NumFields() != 1 || g.Name() == "array" || strings.HasSuffix(g.Name(), "_tuple")
}

// --- reading --------------------------------------------------------------------

// deepCol reads a nested column of any shape: a stream per leaf, and a node per shape
// node holding what the batch has of it so far.
type deepCol struct {
	root    *deepNode
	streams []*leafStream
	rows    int
}

// deepNode is a shape node's part of the batch being read.
type deepNode struct {
	s    *shape
	kids []*deepNode
	leaf *leafStream // its first leaf's

	n     int   // its values in the batch
	elems int32 // a List's elements in the batch
	offs  []int32
	valid lazyValid
}

// leafStream is one leaf's levels, read a block at a time, as listCol reads its own;
// its values go to its sink as they are read, a slot of the leaf each, and the levels
// of the rows the last read took are kept for the nodes above it.
type leafStream struct {
	sink           listElems
	maxDef, maxRep int16
	slotDef        int16

	defs, reps []int16 // the block read last
	nLev, pos  int
	eof        bool

	tdefs, treps []int16 // the levels of the rows the last read took
}

// newDeepReader opens a stream for each of the column's leaves, through open, and the
// nodes of its shape over them.
func newDeepReader(name string, root *shape, leaves []int, sc *schema.Schema,
	open func(ci int) (file.ColumnChunkReader, error)) (colReader, error) {

	c := &deepCol{}
	var walk func(s *shape) (*deepNode, error)
	walk = func(s *shape) (*deepNode, error) {
		d := &deepNode{s: s}
		if s.kind == shapeLeaf {
			ci := leaves[s.first]
			cr, err := open(ci)
			if err != nil {
				return nil, err
			}
			sink, err := newListElems(cr, sc.Column(ci), s.dt)
			if err != nil {
				cr.Close()
				return nil, err
			}
			c.streams = append(c.streams, &leafStream{sink: sink, maxDef: s.maxDef, maxRep: s.maxRep,
				slotDef: s.slot.def})
		}
		for _, k := range s.kids {
			kd, err := walk(k)
			if err != nil {
				return nil, err
			}
			d.kids = append(d.kids, kd)
		}
		return d, nil
	}
	root2, err := walk(root)
	if err == nil && len(c.streams) != len(leaves) {
		err = uerr.Internalf("scan_parquet: column %q has %d leaves and a shape of %d",
			name, len(leaves), len(c.streams))
	}
	if err != nil {
		c.close()
		return nil, err
	}
	var bind func(d *deepNode)
	bind = func(d *deepNode) {
		d.leaf = c.streams[d.s.first]
		for _, k := range d.kids {
			bind(k)
		}
	}
	bind(root2)
	c.root = root2
	return c, nil
}

func (c *deepCol) read(n int) (int, error) {
	rows := -1
	for i, l := range c.streams {
		got, err := l.take(n)
		if err != nil {
			return 0, err
		}
		// Every leaf of a column holds the same rows; see structCol.read.
		if rows == -1 {
			rows = got
		} else if got != rows {
			return 0, uerr.New(uerr.KindValue, "scan_parquet",
				"the leaves of a nested column disagree on row count (%d in its first, %d in leaf %d)",
				rows, got, i+1)
		}
	}
	if err := c.root.step(); err != nil {
		return 0, err
	}
	if err := c.root.agree(); err != nil {
		return 0, err
	}
	if got := c.root.count(); got != c.rows+rows {
		return 0, uerr.New(uerr.KindValue, "scan_parquet",
			"a nested column holds %d values in %d rows", got, c.rows+rows)
	}
	c.rows += rows
	return rows, nil
}

// step adds what the last read took to the node and to every node under it, each from
// its first leaf's levels.
func (d *deepNode) step() error {
	s := d.s
	defs, reps := d.leaf.tdefs, d.leaf.treps
	switch s.kind {
	case shapeStruct:
		for j, def := range defs {
			if def >= s.slot.def && reps[j] <= s.slot.rep {
				d.appendValid(def >= s.present)
				d.n++
			}
		}
	case shapeList:
		e := s.kids[0].slot
		size, array := int32(0), s.dt.ID() == dtype.TypeArray
		if array {
			size = int32(s.dt.Size())
		}
		open, openValid := false, false
		// closeAt ends the open value at the elements counted so far: an Array's
		// present one has its size of them, as listCol.closeRow checks.
		closeAt := func() error {
			if open && array && openValid {
				if k := d.elems - d.offs[len(d.offs)-1]; k != size {
					return uerr.New(uerr.KindValue, "scan_parquet",
						"a column of %s, as the file's Arrow schema has it, holds a value of %d elements", s.dt, k).
						Hint("cast it to a List, or rewrite the file: every value of an Array has its size")
				}
			}
			return nil
		}
		for j, def := range defs {
			rep := reps[j]
			if def >= s.slot.def && rep <= s.slot.rep {
				if err := closeAt(); err != nil {
					return err
				}
				d.offs = append(d.offs, d.elems)
				open, openValid = true, def >= s.present
				d.appendValid(openValid)
				d.n++
			}
			if def >= e.def && rep <= e.rep {
				d.elems++
			}
		}
		// A read ends where a row does, so the last value is whole.
		if err := closeAt(); err != nil {
			return err
		}
	}
	for _, k := range d.kids {
		if err := k.step(); err != nil {
			return err
		}
	}
	return nil
}

func (d *deepNode) appendValid(ok bool) {
	if ok {
		d.valid.appendValid(1)
	} else {
		d.valid.appendWord(0, 1)
	}
}

// count is the node's values in the batch: a leaf's are its sink's.
func (d *deepNode) count() int {
	if d.s.kind == shapeLeaf {
		return d.leaf.sink.count()
	}
	return d.n
}

// agree checks that each node's children hold what it counted of them, each from its
// own leaves: a Struct's fields one value for each of its own, a List's element its
// elements.
func (d *deepNode) agree() error {
	want := d.n
	if d.s.kind == shapeList {
		want = int(d.elems)
	}
	for _, k := range d.kids {
		if got := k.count(); got != want {
			return uerr.New(uerr.KindValue, "scan_parquet",
				"the leaves of a nested column disagree: a %s holds %d values where its %s says %d",
				k.s.dt, got, d.s.dt, want)
		}
		if err := k.agree(); err != nil {
			return err
		}
	}
	return nil
}

func (c *deepCol) finish(name string) *data.Column {
	c.rows = 0
	return c.root.finish(name)
}

// finish builds the node's column of the batch and starts the next: fresh buffers,
// for the reason fixedCol gives.
func (d *deepNode) finish(name string) *data.Column {
	s := d.s
	switch s.kind {
	case shapeLeaf:
		return d.leaf.sink.finish(name, s.dt)
	case shapeStruct:
		fields := make([]*data.Column, len(d.kids))
		for i, k := range d.kids {
			fields[i] = k.finish(s.dt.Fields()[i].Name)
		}
		col := data.NewStructLen(name, d.n, fields, d.valid.finish())
		d.n = 0
		return col
	}
	// NewList copies the offsets, so they are kept.
	offs := append(d.offs, d.elems)
	child := d.kids[0].finish("item")
	col := data.NewList(name, offs, child, d.valid.finish()).WithDType(s.dt)
	d.n, d.elems, d.offs = 0, 0, offs[:0]
	return col
}

func (c *deepCol) close() error {
	var first error
	for _, l := range c.streams {
		if err := l.sink.close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (l *leafStream) refill() error {
	if l.eof {
		return nil
	}
	if cap(l.defs) < listLevelBlock {
		l.defs = make([]int16, listLevelBlock)
		l.reps = make([]int16, listLevelBlock)
	}
	total, err := l.sink.readLevels(l.defs[:listLevelBlock], l.reps[:listLevelBlock])
	if err != nil {
		return err
	}
	l.nLev, l.pos = total, 0
	l.sink.resetCursor()
	if total == 0 {
		l.eof = true
	}
	return nil
}

// take reads the levels of up to n rows, its values into the sink, and keeps the
// levels; it is the rows it took, fewer than n only at the end of the chunk. A row
// begins at a repetition level of 0, so a read stops on the level that would begin the
// row past n, and the next resumes there.
func (l *leafStream) take(n int) (int, error) {
	l.tdefs, l.treps = l.tdefs[:0], l.treps[:0]
	rows := 0
	for {
		if l.pos >= l.nLev {
			if err := l.refill(); err != nil {
				return 0, err
			}
			if l.eof {
				return rows, nil
			}
		}
		for ; l.pos < l.nLev; l.pos++ {
			// A column with no level of a kind has none read: arrow-go leaves the
			// slice as it was.
			var def, rep int16
			if l.maxDef > 0 {
				def = l.defs[l.pos]
			}
			if l.maxRep > 0 {
				rep = l.reps[l.pos]
			}
			if def < 0 || def > l.maxDef || rep < 0 || rep > l.maxRep {
				return 0, uerr.New(uerr.KindValue, "scan_parquet",
					"a nested column's leaf holds the levels (%d, %d), past its (%d, %d)",
					def, rep, l.maxDef, l.maxRep)
			}
			if rep == 0 {
				if rows == n {
					return rows, nil
				}
				rows++
			} else if rows == 0 {
				return 0, uerr.New(uerr.KindValue, "scan_parquet",
					"a nested column's leaf begins a row at the repetition level %d", rep)
			}
			switch {
			case def == l.maxDef:
				l.sink.appendVal()
			case def >= l.slotDef:
				// A slot of the leaf, null; a shallower level is an empty or a null
				// list above it, and has none.
				l.sink.appendNull()
			}
			l.tdefs = append(l.tdefs, def)
			l.treps = append(l.treps, rep)
		}
	}
}
