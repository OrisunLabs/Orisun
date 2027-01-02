package library

import (
	"fmt"
	"testing"
	"time"

	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

type reply struct {
	Result json.RawMessage
	Error  *responseError
}

func send(t *testing.T, l *Library, store uint64, method, params string) reply {
	t.Helper()
	var decoded reply
	payload := l.Call([]byte(fmt.Sprintf(`{"store":%d,"method":%q,"params":%s}`, store, method, params)))
	require.NoError(t, json.Unmarshal(payload, &decoded), string(payload))
	return decoded
}

func openTestStore(t *testing.T, l *Library) uint64 {
	t.Helper()
	opened := send(t, l, 0, "open", fmt.Sprintf(`{"dir":%q,"log_level":"error"}`, t.TempDir()))
	require.Nil(t, opened.Error)
	var result struct{ Store uint64 }
	require.NoError(t, json.Unmarshal(opened.Result, &result))
	t.Cleanup(func() { send(t, l, result.Store, "close", `{}`) })
	require.Nil(t, send(t, l, result.Store, "ensure_boundary", `{"name":"orders"}`).Error)
	return result.Store
}

func TestInvalidRequestsReturnCodes(t *testing.T) {
	l := New()
	id := openTestStore(t, l)
	for name, tc := range map[string]struct {
		store                uint64
		method, params, code string
	}{
		"unknown method":   {id, "nope", `{}`, "UNIMPLEMENTED"},
		"unknown store":    {id + 1, "read", `{}`, "NOT_FOUND"},
		"misspelled field": {id, "append", `{"boundary":"orders","events":[{"event_type":"A"}],"consistancy":[]}`, "INVALID_ARGUMENT"},
		"wrong type":       {id, "read", `{"boundary":7}`, "INVALID_ARGUMENT"},
		"no directory":     {0, "open", `{}`, "INVALID_ARGUMENT"},
		"unknown boundary": {id, "read", `{"boundary":"missing"}`, "FAILED_PRECONDITION"},
		"no subscription":  {id, "next", `{"subscription":9}`, "NOT_FOUND"},
	} {
		got := send(t, l, tc.store, tc.method, tc.params)
		require.NotNil(t, got.Error, name)
		require.Equal(t, tc.code, got.Error.Code, "%s: %s", name, got.Error.Message)
	}
	require.Contains(t, string(l.Call([]byte(`{`))), "INVALID_ARGUMENT")
}

func TestCloseEndsWaitingCallsAndRejectsLaterOnes(t *testing.T) {
	l := New()
	id := openTestStore(t, l)
	require.Nil(t, send(t, l, id, "subscribe", `{"boundary":"orders","subscriber_name":"s","after_position":{}}`).Error)
	waiting := make(chan reply, 1)
	go func() { waiting <- send(t, l, id, "next", `{"subscription":1}`) }()
	time.Sleep(200 * time.Millisecond)

	closed := make(chan reply, 2)
	for range 2 {
		go func() { closed <- send(t, l, id, "close", `{}`) }()
	}
	for range 2 {
		got := <-closed
		require.True(t, got.Error == nil || got.Error.Code == "UNAVAILABLE")
	}
	got := <-waiting
	require.Nil(t, got.Error)
	require.JSONEq(t, `{"event":null}`, string(got.Result))
	require.Equal(t, "UNAVAILABLE", send(t, l, id, "read", `{"boundary":"orders"}`).Error.Code)

	// A host that was not waiting sees the same end.
	got = send(t, l, id, "next", `{"subscription":1}`)
	require.Nil(t, got.Error)
	require.JSONEq(t, `{"event":null}`, string(got.Result))
	require.Nil(t, send(t, l, id, "unsubscribe", `{"subscription":1}`).Error)
}

func TestClosingAnOwnerReleasesItsStoresEvenWhileOneOpens(t *testing.T) {
	l := New()
	open := func(dir string, owner int) reply {
		return send(t, l, 0, "open", fmt.Sprintf(`{"dir":%q,"log_level":"error","owner":%d}`, dir, owner))
	}
	kept := t.TempDir()
	require.Nil(t, open(kept, 1000).Error)
	for owner := 1; owner <= 20; owner++ {
		first, second := t.TempDir(), t.TempDir()
		require.Nil(t, open(first, owner).Error)
		opening := make(chan reply, 1)
		go func() { opening <- open(second, owner) }()
		time.Sleep(time.Duration(owner) * time.Millisecond)
		require.Nil(t, send(t, l, 0, "close_owner", fmt.Sprintf(`{"owner":%d}`, owner)).Error)

		for _, dir := range []string{first, second} {
			require.Nil(t, open(dir, 1000).Error)
		}
		<-opening
		require.Equal(t, "CANCELED", open(t.TempDir(), owner).Error.Code)
	}
	require.Equal(t, "FAILED_PRECONDITION", open(kept, 1000).Error.Code)
	require.Nil(t, send(t, l, 0, "close_owner", `{"owner":1000}`).Error)
}
