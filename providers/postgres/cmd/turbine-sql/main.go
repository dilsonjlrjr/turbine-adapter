// Command turbine-sql prints the SQL that brings a PostgreSQL schema to the
// version embedded in this build of the postgres provider, for a DBA to
// publish when the application runs with migrations=verify.
//
//	go run ./cmd/turbine-sql -schema turbine > turbine.sql
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/turbine-adapter/turbinedb/providers/postgres"
)

func main() {
	schema := flag.String("schema", postgres.DefaultSchema, "schema name")
	flag.Parse()
	script, err := postgres.MigrationScript(*schema)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Print(script)
}
