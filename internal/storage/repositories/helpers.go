package repositories

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type DBTX interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type rowScanner interface {
	Scan(dest ...any) error
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError

	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func cloneJSON(src []byte) json.RawMessage {
	if len(src) == 0 {
		return json.RawMessage(`{}`)
	}

	dst := make([]byte, len(src))
	copy(dst, src)

	return json.RawMessage(dst)
}

func JSONValue(src json.RawMessage) []byte {
	if len(src) == 0 {
		return []byte(`{}`)
	}

	dst := make([]byte, len(src))
	copy(dst, src)

	return dst
}

func nullString(value *string) any {
	if value == nil {
		return nil
	}

	return *value
}

func nullInt(value *int) any {
	if value == nil {
		return nil
	}

	return *value
}

func nullTime(value *time.Time) any {
	if value == nil {
		return nil
	}

	return *value
}

func nullableString(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}

	v := value.String
	return &v
}

func nullableInt(value sql.NullInt32) *int {
	if !value.Valid {
		return nil
	}

	v := int(value.Int32)
	return &v
}

func nullableTime(value sql.NullTime) *time.Time {
	if !value.Valid {
		return nil
	}

	v := value.Time
	return &v
}

func scanUUID(value pgtype.UUID) string {
	return value.String()
}

func mapQueryError(err error, notFound error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return notFound
	}

	return err
}
