package postgrestest

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strconv"
	"testing"

	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// Another local server may hold a port on loopback alone. Occupy the ports
// Docker would hand out next if it were choosing, and require the connection to reach the container.
func TestStartAvoidsPortsHeldOnLoopback(t *testing.T) {
	start := func() *Server {
		server, err := Start(t.Context(), Config{Image: "postgres:13", User: "test", Password: "test", Database: "testdb"})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, server.Terminate(context.Background())) })
		return server
	}
	first, err := strconv.Atoi(start().Port)
	require.NoError(t, err)
	held := 0
	for port := first + 1; port <= first+8; port++ {
		listener, err := net.Listen("tcp4", net.JoinHostPort(loopback, strconv.Itoa(port)))
		if err != nil {
			continue // already in use, which serves the test equally well
		}
		held++
		t.Cleanup(func() { _ = listener.Close() })
	}
	require.NotZero(t, held)

	server := start()
	db, err := sql.Open("postgres", fmt.Sprintf("host=%s port=%s user=test password=test dbname=testdb sslmode=disable connect_timeout=5", server.Host, server.Port))
	require.NoError(t, err)
	defer db.Close()
	var user string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT current_user").Scan(&user))
	require.Equal(t, "test", user)
}
