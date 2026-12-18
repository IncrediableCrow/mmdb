package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime/debug"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func run(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if os.Getenv("P10_READ") == "1" {
		var amount int
		if err := tx.QueryRow(ctx, "SELECT amount FROM accounts WHERE id=$1", int64(1)).Scan(&amount); err != nil || amount != 100 {
			return fmt.Errorf("SELECT amount: %d, %w", amount, err)
		}
		if _, err := tx.Exec(ctx, "UPDATE accounts SET amount=amount+$1 WHERE id=$2", int16(0), int64(1)); err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		fmt.Println("SELECT 100 / UPDATE / COMMIT")
		return nil
	}
	id := int64(51)
	if value := os.Getenv("P10_ROW_ID"); value != "" {
		id, err = strconv.ParseInt(value, 10, 64)
		if err != nil {
			return err
		}
	}
	tag, err := tx.Exec(ctx, "INSERT INTO accounts(id,shard,amount) VALUES($1,$2,$3)", id, int32(2), int16(4))
	if err != nil {
		return err
	}
	fmt.Println("STATEMENT", tag.RowsAffected())
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	fmt.Println(tag, "COMMIT")
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == "github.com/jackc/pgx/v5" {
				fmt.Println(dep.Path, dep.Version)
			}
		}
	}
	return nil
}

func main() {
	if err := run(context.Background()); err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) {
			fmt.Fprintln(os.Stderr, "SQLSTATE", pg.SQLState())
		} else {
			fmt.Fprintln(os.Stderr, err)
		}
		os.Exit(1)
	}
}
