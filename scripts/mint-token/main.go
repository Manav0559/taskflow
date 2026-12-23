// Command mint-token prints an HS256 JWT accepted by the api service, for local
// development and load testing. The secret comes from -secret, else $JWT_SECRET,
// else the docker-compose default.
//
//	export TASKFLOW_TOKEN=$(go run ./scripts/mint-token)
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/manavsingla/taskflow/internal/api"
)

func main() {
	defSecret := os.Getenv("JWT_SECRET")
	if defSecret == "" {
		defSecret = "dev-secret-change-me"
	}
	secret := flag.String("secret", defSecret, "JWT_SECRET the api was started with")
	subject := flag.String("sub", "local-dev", "token subject")
	ttl := flag.Duration("ttl", 24*time.Hour, "token lifetime")
	flag.Parse()

	tok, err := api.MintToken(*secret, *subject, *ttl)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mint token:", err)
		os.Exit(1)
	}
	fmt.Println(tok)
}
