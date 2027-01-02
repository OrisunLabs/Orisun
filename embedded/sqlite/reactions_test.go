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
		tellProgress(t, feeAccounts*feeMonths, func() (int, error) { return storagecontract.CountFees(t.Context(), store.OrisunServer, "fees") })
		return
	}
	dir = t.TempDir()
	clock := &storagecontract.Clock{}
	clock.Set("2026-01-15T12:00:00Z")
	store := startWithBoundary(t, viewConfig(t, dir), "fees", WithClock(clock.Now))
	storagecontract.OpenFeeAccounts(t, store.OrisunServer, "fees", feeAccounts)
	store.Close()

	charges, kills := workAndKill(t, feeAccounts*feeMonths, 200, feeDirectory+"="+dir)
	t.Logf("%d charges, %d kills", charges, kills)
	store = startWithBoundary(t, viewConfig(t, dir), "fees", WithClock(afterFees))
	time.Sleep(time.Second) // for charges that must not happen
	storagecontract.RequireEveryFeeOnce(t, store.OrisunServer, "fees", feeAccounts, feeMonths)
}

// tellProgress is for a process that workAndKill starts.
func tellProgress(t *testing.T, all int, count func() (int, error)) {
	for {
		done, err := count()
		require.NoError(t, err)
		fmt.Println("\ndone", done)
		if done >= all {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// workAndKill runs the current test in processes of its own, and kills each of
// them once it has done up to step more, until all is done.
func workAndKill(t *testing.T, all, step int, environment string) (done, kills int) {
	t.Helper()
	for done < all {
		require.Less(t, kills, 200, "%d done", done)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		child := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$")
		child.Env = append(os.Environ(), environment)
		output, err := child.StdoutPipe()
		require.NoError(t, err)
		require.NoError(t, child.Start())
		// The reaction must be at work when it is killed, whatever starting takes.
		until := done + 1 + rand.IntN(step)
		lines := bufio.NewScanner(output)
		for lines.Scan() {
			if count, ok := strings.CutPrefix(lines.Text(), "done "); ok {
				_, err := fmt.Sscan(count, &done)
				require.NoError(t, err)
				if done >= until || done >= all {
					break
				}
			}
		}
		require.NoError(t, child.Process.Kill())
		_ = child.Wait()
		cancel()
		kills++
	}
	return done, kills
}

func TestMessages(t *testing.T) {
	store := startWithBoundary(t, viewConfig(t, t.TempDir()), "bank")
	openBoundary(t, store, "ledger")
	storagecontract.Messages(t, store.OrisunServer, store, "bank", "ledger")
}

const (
	messageDirectory = "ORISUN_TEST_MESSAGE_DIRECTORY"
	messagePostings  = 1000
)

// TestMessagesSurviveKills kills the process while two boundaries ask and answer
// each other.
func TestMessagesSurviveKills(t *testing.T) {
	start := func(dir string) *Store {
		store := startWithBoundary(t, viewConfig(t, dir), "bank")
		openBoundary(t, store, "ledger")
		return store
	}
	if dir := os.Getenv(messageDirectory); dir != "" { // the process to kill
		store := start(dir)
		tellProgress(t, 2*messagePostings, func() (int, error) {
			return storagecontract.CountMessages(t.Context(), store.OrisunServer, "bank", "ledger")
		})
		return
	}
	dir := t.TempDir()
	store := start(dir)
	storagecontract.OpenMessages(t, store.OrisunServer, "bank", "ledger", messagePostings)
	store.Close()
	done, kills := workAndKill(t, 2*messagePostings, 300, messageDirectory+"="+dir)
	t.Logf("%d messages, %d kills", done, kills)
	store = start(dir)
	time.Sleep(time.Second) // for messages that must not be sent
	storagecontract.RequireEveryMessageOnce(t, store.OrisunServer, "bank", "ledger", messagePostings)
}

func TestDefinitions(t *testing.T) {
	clock := &storagecontract.Clock{}
	clock.Set("2026-01-15T12:00:00Z")
	store := startWithBoundary(t, viewConfig(t, t.TempDir()), "samples", WithClock(clock.Now))
	openBoundary(t, store, "other")
	storagecontract.Definitions(t, store.OrisunServer, "samples", "other", clock)
}
