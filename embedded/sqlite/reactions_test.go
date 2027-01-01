package sqlite

import (
	"bufio"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/stretchr/testify/require"
)

func TestReactions(t *testing.T) {
	clock := &storagecontract.Clock{}
	clock.Set("2026-01-15T12:00:00Z")
	store := startWithBoundary(t, viewConfig(t, t.TempDir()), "fees", WithClock(clock.Now))
	storagecontract.Reactions(t, store.OrisunServer, store, "fees", clock)
}

const (
	feeDirectory = "ORISUN_TEST_FEE_DIRECTORY"
	feeAccounts  = 60
	feeMonths    = 24
)

// afterFees is when feeMonths have passed.
func afterFees() time.Time { return time.Date(2028, 1, 2, 0, 0, 0, 0, time.UTC) }

// TestReactionsSurviveKills kills the process again and again while a reaction
// catches up with two years.
func TestReactionsSurviveKills(t *testing.T) {
	dir := os.Getenv(feeDirectory)
	if dir != "" { // the process to kill
		store := startWithBoundary(t, viewConfig(t, dir), "fees", WithClock(afterFees))
		for {
			charges, err := storagecontract.CountFees(t.Context(), store.OrisunServer, "fees")
			require.NoError(t, err)
			fmt.Println("\ncharges", charges)
			if charges >= feeAccounts*feeMonths {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	dir = t.TempDir()
	clock := &storagecontract.Clock{}
	clock.Set("2026-01-15T12:00:00Z")
	store := startWithBoundary(t, viewConfig(t, dir), "fees", WithClock(clock.Now))
	storagecontract.OpenFeeAccounts(t, store.OrisunServer, "fees", feeAccounts)
	store.Close()

	charges, kills := 0, 0
	for charges < feeAccounts*feeMonths {
		require.Less(t, kills, 200, "%d charges", charges)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestReactionsSurviveKills$")
		child.Env = append(os.Environ(), feeDirectory+"="+dir)
		output, err := child.StdoutPipe()
		require.NoError(t, err)
		require.NoError(t, child.Start())
		// The reaction must be at work when it is killed, whatever starting takes.
		until := charges + 1 + rand.IntN(200)
		lines := bufio.NewScanner(output)
		for lines.Scan() {
			if count, ok := strings.CutPrefix(lines.Text(), "charges "); ok {
				_, err := fmt.Sscan(count, &charges)
				require.NoError(t, err)
				if charges >= until || charges >= feeAccounts*feeMonths {
					break
				}
			}
		}
		require.NoError(t, child.Process.Kill())
		_ = child.Wait()
		cancel()
		kills++
	}
	t.Logf("%d charges, %d kills", charges, kills)
	store = startWithBoundary(t, viewConfig(t, dir), "fees", WithClock(afterFees))
	time.Sleep(time.Second) // for charges that must not happen
	storagecontract.RequireEveryFeeOnce(t, store.OrisunServer, "fees", feeAccounts, feeMonths)
}
