package postgres

import (
	"testing"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestConnectionStringKeepsEveryValueIntact(t *testing.T) {
	for _, password := range []string{"plain", "password@1", "two words", `it's`, `back\slash`, `end\`, "x' host=elsewhere", ""} {
		parsed, err := pgx.ParseConfig(connectionString(config.PostgresDBConfig{
			Host: "db.internal", Port: "5433", User: "some user", Password: password, Name: "my db", SSLMode: "disable",
		}))
		require.NoError(t, err)
		require.Equal(t, password, parsed.Password)
		require.Equal(t, "db.internal", parsed.Host)
		require.EqualValues(t, 5433, parsed.Port)
		require.Equal(t, "some user", parsed.User)
		require.Equal(t, "my db", parsed.Database)
	}
}
