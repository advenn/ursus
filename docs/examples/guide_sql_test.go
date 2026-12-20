package examples_test

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/advenn/ursus"
)

// --- the user guide: SQL -----------------------------------------------------------

// The SQL chapter asks of the joins chapter's frames, customers and orders.

func Example_sqlQuery() {
	ctx := context.Background()
	sc := ursus.NewSQLContext()
	if err := sc.Register("customers", customers()); err != nil {
		log.Fatal(err)
	}
	if err := sc.Register("orders", orders()); err != nil {
		log.Fatal(err)
	}
	lf, err := sc.Execute(ctx, `
		SELECT name, sum(amount) AS total, count(*) AS n
		FROM orders JOIN customers USING (customer_id)
		GROUP BY name
		ORDER BY total DESC`)
	if err != nil {
		log.Fatal(err)
	}
	show(lf)
	// Output:
	// shape: (3, 3)
	// ┌────────┬─────────┬───────┐
	// │ name   │ total   │ n     │
	// │ String │ Float64 │ Int64 │
	// ├────────┼─────────┼───────┤
	// │ "Cai"  │ 40      │ 1     │
	// │ "Ada"  │ 35      │ 2     │
	// │ "Dee"  │ 15      │ 1     │
	// └────────┴─────────┴───────┘
}

func Example_sqlSelf() {
	// A frame's own SQL names it self; ? is a parameter, bound as a value.
	lf, err := orders().SQL(context.Background(),
		`SELECT "order", amount FROM self WHERE amount > ? ORDER BY amount DESC`, 20)
	if err != nil {
		log.Fatal(err)
	}
	show(lf)
	// Output:
	// shape: (3, 2)
	// ┌───────┬─────────┐
	// │ order │ amount  │
	// │ Int64 │ Float64 │
	// ├───────┼─────────┤
	// │ 13    │ 99      │
	// │ 11    │ 40      │
	// │ 10    │ 25      │
	// └───────┴─────────┘
}

func Example_sqlNames() {
	// An expression without an alias is named as DuckDB names it.
	lf, err := orders().SQL(context.Background(), `
		SELECT "order", amount * 2, amount > 20
		FROM self WHERE customer_id = 1 ORDER BY "order"`)
	if err != nil {
		log.Fatal(err)
	}
	show(lf)
	// Output:
	// shape: (2, 3)
	// ┌───────┬──────────────┬───────────────┐
	// │ order │ (amount * 2) │ (amount > 20) │
	// │ Int64 │ Float64      │ Bool          │
	// ├───────┼──────────────┼───────────────┤
	// │ 10    │ 50           │ true          │
	// │ 12    │ 20           │ false         │
	// └───────┴──────────────┴───────────────┘
}

func Example_sqlAndMethods() {
	// A query is a LazyFrame: methods go on where the SQL stops, and the optimizer
	// sees both.
	ctx := context.Background()
	sc := ursus.NewSQLContext()
	if err := sc.Register("orders", orders()); err != nil {
		log.Fatal(err)
	}
	lf, err := sc.Execute(ctx,
		`SELECT customer_id, sum(amount) AS total FROM orders GROUP BY ALL`)
	if err != nil {
		log.Fatal(err)
	}
	show(lf.Filter(ursus.Col("total").Gt(20)).Sort(ursus.Asc(ursus.Col("customer_id"))))
	// Output:
	// shape: (3, 2)
	// ┌─────────────┬─────────┐
	// │ customer_id │ total   │
	// │ Int64       │ Float64 │
	// ├─────────────┼─────────┤
	// │ 1           │ 35      │
	// │ 3           │ 40      │
	// │ 5           │ 99      │
	// └─────────────┴─────────┘
}

func Example_sqlRefused() {
	// SQL outside what ursus answers is refused by name, at its place in the query.
	sc := ursus.NewSQLContext()
	if err := sc.Register("orders", orders()); err != nil {
		log.Fatal(err)
	}
	_, err := sc.Execute(context.Background(),
		"SELECT * FROM orders, LATERAL (SELECT 1) AS x")
	var se *ursus.SQLError
	if errors.As(err, &se) {
		fmt.Println(se.Line, se.Column, errors.Is(err, ursus.ErrUnsupported))
	}
	// Output:
	// 1 23 true
}
