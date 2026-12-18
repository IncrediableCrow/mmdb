// Проверка обычного клиента database/sql с lib/pq.
package main

import (
	"database/sql"
	"fmt"
	"log"
	"os"
	"runtime/debug"
	"strconv"

	_ "github.com/lib/pq"
)

func read(ctx *sql.DB) error {
	tx, err := ctx.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.Prepare("SELECT amount FROM accounts WHERE id=$1")
	if err != nil {
		return err
	}
	defer stmt.Close()
	var amount int
	if err = stmt.QueryRow(1).Scan(&amount); err != nil || amount != 100 {
		return fmt.Errorf("SELECT amount: %d, %w", amount, err)
	}
	if _, err = tx.Exec("UPDATE accounts SET amount=amount+$1 WHERE id=$2", 0, 1); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	fmt.Println("SELECT 100 / UPDATE / COMMIT")
	return nil
}

func run() error {
	if os.Getenv("P10_READ") == "1" {
		db, err := sql.Open("postgres", "")
		if err != nil {
			return err
		}
		defer db.Close()
		return read(db)
	}
	id, err := strconv.ParseInt(os.Getenv("P10_ROW_ID"), 10, 64)
	if err != nil {
		return err
	}
	db, err := sql.Open("postgres", "")
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("INSERT INTO accounts(id,shard,amount) VALUES ($1,$2,$3)", id, 2, 4); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	fmt.Println("COMMIT")
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == "github.com/lib/pq" {
				fmt.Println(dep.Path, dep.Version)
			}
		}
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
