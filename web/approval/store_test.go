package approval

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func openTestApprovalJournal(t *testing.T, dir string) *Store {
	t.Helper()
	store, err := OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func journalApprovalFixture(id string) Record {
	return Record{
		ID: id, Node: "dry-run-node", Account: "paper", Applicant: "agent",
		Action: "close", Actor: "agent-token", IdempotencyKey: id, Fingerprint: "fingerprint-" + id,
		Status: "pending", ExpiresAtMS: time.Now().Add(time.Hour).UnixMilli(),
		Preview: Preview{Notional: map[string]float64{"USDT": 0.1}},
		Command: Command{OrderID: 42},
	}
}

func createJournalFixture(t *testing.T, store *Store, record Record) Record {
	t.Helper()
	created, err := store.Create(record, "", time.Hour, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return created
}

func TestApprovalStoreRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "paper #1")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store := openTestApprovalJournal(t, dir)
	info, err := os.Stat(filepath.Join(dir, StoreFilename))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("database mode %o", info.Mode().Perm())
	}
	var synchronous int
	if err := store.db.QueryRow("PRAGMA synchronous").Scan(&synchronous); err != nil || synchronous != 2 {
		t.Fatalf("SQLite synchronous=%d, err=%v", synchronous, err)
	}

	request := journalApprovalFixture("operation")
	created := createJournalFixture(t, store, request)
	other := createJournalFixture(t, store, journalApprovalFixture("other"))
	created.Status, created.Approver = "approved", "operator"
	if err := store.Transition(created, "pending", nil); err != nil {
		t.Fatal(err)
	}
	dispatch := created
	dispatch.Status = "dispatching"
	if err := store.Transition(dispatch, "approved", nil); err != nil {
		t.Fatal(err)
	}
	before, err := store.Get(created.Node, created.Account, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openTestApprovalJournal(t, dir)
	after, err := store.Get(created.Node, created.Account, created.ID)
	if err != nil || !reflect.DeepEqual(before, after) || after.Status != "dispatching" ||
		after.DispatchedAtMS == 0 || after.ApprovedAtMS == 0 || after.Approver != "operator" ||
		after.Command.OrderID != request.Command.OrderID {
		t.Fatalf("reopened record = %+v, err=%v", after, err)
	}
	retry, err := store.Create(request, "", time.Hour, 1, 1)
	if err != nil || !reflect.DeepEqual(retry, after) {
		t.Fatalf("duplicate after restart = %+v, err=%v", retry, err)
	}
	prior, err := store.GetByKey(request)
	if err != nil || !reflect.DeepEqual(prior, after) {
		t.Fatalf("key lookup after restart = %+v, err=%v", prior, err)
	}
	foreign := request
	foreign.Applicant = "different-applicant"
	if _, err := store.GetByKey(foreign); !errors.Is(err, ErrNotFound) {
		t.Fatalf("wrong applicant key lookup: %v", err)
	}
	request.Fingerprint = "changed"
	if _, err := store.Create(request, "", time.Hour, 1, 1); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed fingerprint: %v", err)
	}
	if _, err := store.Get(created.Node, "different-account", created.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("wrong account: %v", err)
	}
	if err := store.Transition(dispatch, "approved", nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate dispatch after restart: %v", err)
	}
	other.Status = "dispatching"
	if err := store.Transition(other, "pending", &DispatchLimits{MaxInFlight: 1}); !errors.Is(err, ErrLimit) {
		t.Fatalf("unresolved dispatch must reserve a concurrency slot: %v", err)
	}
}

func TestApprovalStoreCreateLimitsAndScopedList(t *testing.T) {
	store := openTestApprovalJournal(t, t.TempDir())
	first := createJournalFixture(t, store, journalApprovalFixture("first"))
	second := journalApprovalFixture("second")
	if _, err := store.Create(second, "", time.Hour, 1, 0); !errors.Is(err, ErrLimit) {
		t.Fatalf("request rate: %v", err)
	}
	if _, err := store.Create(second, "", time.Hour, 0, 1); !errors.Is(err, ErrLimit) {
		t.Fatalf("pending cap: %v", err)
	}
	first.Status = "rejected"
	if err := store.Transition(first, "pending", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Create(second, "", time.Hour, 1, 1); !errors.Is(err, ErrLimit) {
		t.Fatalf("rejection released request rate: %v", err)
	}
	if _, err := store.Create(second, "", time.Hour, 0, 1); err != nil {
		t.Fatal(err)
	}
	for i := range 51 {
		createJournalFixture(t, store, journalApprovalFixture(fmt.Sprintf("recent-%02d", i)))
	}
	other := journalApprovalFixture("first")
	other.ID = "other-applicant"
	other.Applicant = "another-agent"
	if _, err := store.Create(other, "", time.Hour, 1, 1); err != nil {
		t.Fatal(err)
	}
	isolated := journalApprovalFixture("first")
	isolated.Node = "another-node"
	createJournalFixture(t, store, isolated)
	isolated = journalApprovalFixture("first")
	isolated.Account = "another-account"
	createJournalFixture(t, store, isolated)

	now := time.Now().UnixMilli()
	records, count, _, err := store.List(first.Node, first.Account, "", now, 0, 50)
	if err != nil || len(records) != 50 || count != 53 || records[0].ID != other.ID {
		t.Fatalf("admin list: len=%d active=%d err=%v", len(records), count, err)
	}
	records, count, _, err = store.List(first.Node, first.Account, first.Applicant, now, 0, 50)
	if err != nil || len(records) != 50 || count != 52 || records[0].ID != "recent-50" {
		t.Fatalf("applicant list: len=%d active=%d err=%v", len(records), count, err)
	}
	records, count, _, err = store.List(first.Node, first.Account, first.Applicant, now+time.Hour.Milliseconds(), 0, 50)
	if err != nil || len(records) != 50 || count != 0 {
		t.Fatalf("expired pending list: len=%d active=%d err=%v", len(records), count, err)
	}
}

func TestApprovalStoreDispatchBudgetAndExpiry(t *testing.T) {
	dir := t.TempDir()
	store := openTestApprovalJournal(t, dir)
	for i := range 3 {
		record := journalApprovalFixture(fmt.Sprint(i))
		if i == 1 {
			record.Action = "enter"
		}
		record = createJournalFixture(t, store, record)
		record.Status = "dispatching"
		limits := &DispatchLimits{Window: time.Hour, MaxInFlight: 1, MaxCumulative: map[string]float64{"USDT": 0.2}}
		err := store.Transition(record, "pending", limits)
		if i == 2 {
			if !errors.Is(err, ErrLimit) {
				t.Fatalf("cumulative budget across actions after restart: %v", err)
			}
			if err := store.Transition(record, "pending", &DispatchLimits{Window: time.Hour, MaxCalls: 2}); !errors.Is(err, ErrLimit) {
				t.Fatalf("dispatch rate: %v", err)
			}
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		record.Status = "succeeded"
		record.CompletedAtMS = time.Now().UnixMilli()
		record.Preview.Notional = nil
		record.Result = &Result{Submitted: true, CloseCount: 1}
		if err := store.Transition(record, "dispatching", nil); err != nil {
			t.Fatal(err)
		}
		got, err := store.Get(record.Node, record.Account, record.ID)
		if err != nil || got.Status != "succeeded" || !reflect.DeepEqual(got.Result, record.Result) ||
			got.CompletedAtMS != record.CompletedAtMS ||
			got.DispatchedAtMS == 0 || got.Preview.Notional["USDT"] != 0.1 {
			t.Fatalf("completed receipt = %+v, err=%v", got, err)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		store = openTestApprovalJournal(t, dir)
	}

	expiring := journalApprovalFixture("expiring")
	expiring.ExpiresAtMS = time.Now().Add(250 * time.Millisecond).UnixMilli()
	expiring = createJournalFixture(t, store, expiring)
	time.Sleep(time.Until(time.UnixMilli(expiring.ExpiresAtMS)))
	expiring.ExpiresAtMS += time.Hour.Milliseconds()
	expiring.Status = "approved"
	if err := store.Transition(expiring, "pending", nil); !errors.Is(err, ErrExpired) {
		t.Fatalf("expired approval accepted using caller expiry: %v", err)
	}
	expiring.Status = "dispatching"
	if err := store.Transition(expiring, "pending", nil); !errors.Is(err, ErrExpired) {
		t.Fatalf("expired dispatch: %v", err)
	}
}

func TestApprovalStoreCrossConnectionRaces(t *testing.T) {
	dir := t.TempDir()
	first := openTestApprovalJournal(t, dir)
	second := openTestApprovalJournal(t, dir)
	run := func(a, b func() error) [2]error {
		start := make(chan struct{})
		var results [2]chan error
		for i, action := range []func() error{a, b} {
			results[i] = make(chan error, 1)
			go func() {
				<-start
				results[i] <- action()
			}()
		}
		close(start)
		return [2]error{<-results[0], <-results[1]}
	}
	requireOne := func(results [2]error, expected error) {
		t.Helper()
		if !(results[0] == nil && errors.Is(results[1], expected)) &&
			!(results[1] == nil && errors.Is(results[0], expected)) {
			t.Fatalf("want one success and one %v, got %v", expected, results)
		}
	}

	req := journalApprovalFixture("one")
	twin := req
	twin.ID = "duplicate"
	var a, b Record
	errs := run(func() (err error) {
		a, err = first.Create(req, "", time.Hour, 1, 1)
		return err
	}, func() (err error) {
		b, err = second.Create(twin, "", time.Hour, 1, 1)
		return err
	})
	if errs != [2]error{} || a.ID != b.ID || a.ID == "" {
		t.Fatalf("duplicate race = %s, %s, %v", a.ID, b.ID, errs)
	}
	a.Status = "dispatching"
	requireOne(run(func() error { return first.Transition(a, "pending", nil) },
		func() error { return second.Transition(a, "pending", nil) }), ErrConflict)

	one, two := journalApprovalFixture("two"), journalApprovalFixture("three")
	requireOne(run(func() error {
		_, err := first.Create(one, "", time.Hour, 2, 0)
		return err
	}, func() error {
		_, err := second.Create(two, "", time.Hour, 2, 0)
		return err
	}), ErrLimit)
	one.ID, two.ID = "dispatch-one", "dispatch-two"
	one.Applicant, two.Applicant = "another-agent", "another-agent"
	one = createJournalFixture(t, first, one)
	two = createJournalFixture(t, second, two)
	one.Status, two.Status = "dispatching", "dispatching"
	limits := &DispatchLimits{Window: time.Hour, MaxCalls: 1}
	requireOne(run(func() error { return first.Transition(one, "pending", limits) },
		func() error { return second.Transition(two, "pending", limits) }), ErrLimit)
}

func TestStoreListPaging(t *testing.T) {
	store := openTestApprovalJournal(t, t.TempDir())
	var ids []string
	for i := 0; i < 5; i++ {
		record := journalApprovalFixture(fmt.Sprintf("op%d", i))
		createJournalFixture(t, store, record)
		ids = append(ids, record.ID)
	}
	now := time.Now().UnixMilli()
	var got []string
	var cursor int64
	for pages := 0; pages < 10; pages++ {
		records, pending, next, err := store.List("dry-run-node", "paper", "", now, cursor, 2)
		if err != nil || pending != 5 {
			t.Fatalf("page: pending=%d err=%v", pending, err)
		}
		for _, r := range records {
			got = append(got, r.ID)
		}
		if next == 0 {
			break
		}
		cursor = next
	}
	want := []string{"op4", "op3", "op2", "op1", "op0"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("paged order %v, want %v", got, want)
	}
}

func TestDispatchLimitErrorsNameTheQuota(t *testing.T) {
	store := openTestApprovalJournal(t, t.TempDir())
	record := createJournalFixture(t, store, journalApprovalFixture("one"))
	record.Status = "dispatching"
	record.Preview.Notional = map[string]float64{"USDT": 30}
	for want, limits := range map[string]DispatchLimits{
		"max_cumulative.USDT is 20 and 0 is already used":     {Window: time.Hour, MaxCumulative: map[string]float64{"USDT": 20}},
		"daily_max_notional.USDT is 25 and 0 is already used": {DailyNotional: map[string]float64{"USDT": 25}},
	} {
		err := store.Transition(record, "pending", &limits)
		if !errors.Is(err, ErrLimit) || !strings.Contains(err.Error(), want) || !strings.Contains(ToolError(err).Reason, want) {
			t.Fatalf("want %q, got %v", want, err)
		}
		if errors.Is(err, ErrDaily) != strings.HasPrefix(ToolError(err).Reason, "daily_limit") {
			t.Fatalf("daily marker of %v = %q", err, ToolError(err).Reason)
		}
	}
}
