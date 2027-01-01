// Package testdb makes a throwaway database, for the tests and the kill test.
package testdb

import (
	"context"
	"crypto/rand"
	"errors"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// New creates a database on the server in NINELIVES_DB. drop removes it again.
func New(ctx context.Context) (dsn string, drop func() error, err error) {
	base := os.Getenv("NINELIVES_DB")
	if base == "" {
		return "", nil, errors.New("NINELIVES_DB is not set; run `make db` and see the README")
	}
	u, err := url.Parse(base)
	if err != nil {
		return "", nil, errors.New("NINELIVES_DB is not a postgres:// address")
	}
	name := "ninelives_test_" + strings.ToLower(rand.Text()[:10])
	if err := exec(ctx, base, `CREATE DATABASE `+name); err != nil {
		return "", nil, err
	}
	u.Path = "/" + name
	return u.String(), func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		return exec(ctx, base, `DROP DATABASE `+name+` WITH (FORCE)`)
	}, nil
}

func exec(ctx context.Context, dsn, sql string) error {
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	_, err = c.Exec(ctx, sql)
	return errors.Join(err, c.Close(ctx))
}
