package venue

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// downgradeToJSON turns a closed current store into the schema-4 layout an older release wrote: JSON order,
// ExchangeFill and OrderState payloads, no exec_event.order_id column.
func downgradeToJSON(t *testing.T, path string, order ledger.OrderIntent, events []store.CommittedEvent) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	body, _ := ledger.Payload(order)
	if _, err := db.Exec("UPDATE exec_order SET payload=? WHERE id=?", body, order.ID); err != nil {
		t.Fatal(err)
	}
	for _, e := range events {
		if e.Kind == "ExchangeFill" || e.Kind == "OrderState" {
			if _, err := db.Exec("UPDATE exec_event SET payload=? WHERE id=?", string(e.Payload), e.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, q := range []string{"DROP INDEX IF EXISTS exec_event_order", "ALTER TABLE exec_event DROP COLUMN order_id", "DELETE FROM exec_schema", "INSERT INTO exec_schema VALUES(4)"} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
}

func payloadTypes(t *testing.T, db *sql.DB) (order, fill string, orderRef string) {
	t.Helper()
	if err := db.QueryRow("SELECT typeof(payload) FROM exec_order LIMIT 1").Scan(&order); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("SELECT typeof(payload),order_id FROM exec_event WHERE kind='ExchangeFill' LIMIT 1").Scan(&fill, &orderRef); err != nil {
		t.Fatal(err)
	}
	return
}

// TestCompactPayloadMigrationUpgradesAndStaysExact: a schema-4 store with JSON payloads upgrades to the compact
// form in one transaction; the visible state, the committed events as JSON and the idempotency of replays
// are unchanged; a crash inside the migration leaves the old store intact and the upgrade can be repeated.
func TestCompactPayloadMigrationUpgradesAndStaysExact(t *testing.T) {
	s, _, h, path := testStore(t)
	ctx := context.Background()
	order := planOrder(t, s, "upgrade", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
	if err := executorFor(s, h, &fakeExecutionAdapter{}).Send(order.ID, 11); err != nil {
		t.Fatal(err)
	}
	reports := groupFills(order.ID, 3, 0)
	if _, err := s.ApplyFills(ctx, reports); err != nil {
		t.Fatal(err)
	}
	before, _ := s.Snapshot(ctx)
	events, err := s.EventsAfter(ctx, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if o, f, ref := payloadTypes(t, s.Db); o != "blob" || f != "blob" || ref != order.ID {
		t.Fatal("fresh durable store did not write the compact form", o, f, ref)
	}
	key := s.Key
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	downgradeToJSON(t, path, order, events)

	// a crash while finishing the migration rolls everything back
	raw, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec("CREATE TRIGGER crash_upgrade BEFORE INSERT ON exec_schema WHEN NEW.version=6 BEGIN SELECT RAISE(ABORT,'crash'); END"); err != nil {
		t.Fatal(err)
	}
	if reopened, err := store.OpenStore(path, key); err == nil {
		reopened.Close()
		t.Fatal("upgrade survived the injected crash")
	}
	var version int
	var typ string
	if err := raw.QueryRow("SELECT max(version) FROM exec_schema").Scan(&version); err != nil || version != 4 {
		t.Fatal("version moved by a failed upgrade", version, err)
	}
	if err := raw.QueryRow("SELECT typeof(payload) FROM exec_event WHERE kind='ExchangeFill' LIMIT 1").Scan(&typ); err != nil || typ != "text" {
		t.Fatal("failed upgrade changed payloads", typ, err)
	}
	if _, err := raw.Exec("DROP TRIGGER crash_upgrade"); err != nil {
		t.Fatal(err)
	}
	raw.Close()

	upgraded, err := store.OpenStore(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer upgraded.Close()
	if o, f, ref := payloadTypes(t, upgraded.Db); o != "blob" || f != "blob" || ref != order.ID {
		t.Fatal("upgrade left JSON payloads", o, f, ref)
	}
	var jsonStates int
	if err := upgraded.Db.QueryRow("SELECT count(*) FROM exec_event WHERE kind='OrderState' AND (typeof(payload)<>'blob' OR order_id<>?)", order.ID).Scan(&jsonStates); err != nil || jsonStates != 0 {
		t.Fatal("upgrade left JSON OrderState events", jsonStates, err)
	}
	after, _ := upgraded.Snapshot(ctx)
	a, _ := ledger.Payload(before)
	b, _ := ledger.Payload(after)
	if a != b {
		t.Fatalf("upgrade changed state:\n%s\n%s", a, b)
	}
	again, err := upgraded.EventsAfter(ctx, 0, 100)
	if err != nil || len(again) != len(events) {
		t.Fatal(err, len(again), len(events))
	}
	for i := range events {
		if string(events[i].Payload) != string(again[i].Payload) {
			t.Fatalf("event %s JSON changed by the upgrade:\n%s\n%s", events[i].ID, events[i].Payload, again[i].Payload)
		}
	}
	// replays are exact: the same reports are no-ops, a changed one is a reused identity
	applied, err := upgraded.ApplyFills(ctx, reports)
	if err != nil || applied[0] || applied[1] || applied[2] {
		t.Fatal("replay after upgrade applied again", applied, err)
	}
	changed := reports[1]
	changed.Fee = intentPrice("0.5")
	if _, err := upgraded.ApplyFill(ctx, changed); !errors.Is(err, ledger.ErrEventReused) {
		t.Fatal("changed replay accepted after upgrade", err)
	}
	if err := upgraded.PrepareOrder(ctx, order, 10); err != nil {
		t.Fatal("identical frozen order replay refused after upgrade", err)
	}
	order.Steps++
	if err := upgraded.PrepareOrder(ctx, order, 10); err == nil {
		t.Fatal("changed frozen order accepted after upgrade")
	}
}

// TestOrderStateMigrationV6RewritesOnlyExactRows: a schema-5 store (JSON OrderState events, ExchangeFill already
// compact) upgrades in one transaction; every OrderState event that renders back to its exact JSON becomes
// compact, one that does not (a field the event type does not know) stays JSON, and every OrderState event
// carries its order id either way. A crash in the migration leaves the schema-5 store untouched.
func TestOrderStateMigrationV6RewritesOnlyExactRows(t *testing.T) {
	s, _, h, path := testStore(t)
	ctx := context.Background()
	order := planOrder(t, s, "statev6", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
	if err := executorFor(s, h, &fakeExecutionAdapter{}).Send(order.ID, 11); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ApplyFills(ctx, groupFills(order.ID, 3, 0)); err != nil {
		t.Fatal(err)
	}
	events, err := s.EventsAfter(ctx, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var states []store.CommittedEvent
	for _, e := range events {
		if e.Kind == "OrderState" {
			states = append(states, e)
		}
	}
	if len(states) < 3 {
		t.Fatal("expected several OrderState events", len(states))
	}
	var compact int
	if err := s.Db.QueryRow("SELECT count(*) FROM exec_event WHERE kind='OrderState' AND typeof(payload)='blob' AND order_id=?", order.ID).Scan(&compact); err != nil || compact != len(states) {
		t.Fatal("fresh store did not write compact OrderState events with their order id", compact, len(states), err)
	}
	key := s.Key
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	// the schema-5 layout: JSON OrderState events without order id; one carries a field the event does not know
	odd := states[len(states)-1]
	for i, e := range states {
		body := string(e.Payload)
		if e.ID == odd.ID {
			body = body[:len(body)-1] + `,"Extra":1}`
		}
		if _, err := raw.Exec("UPDATE exec_event SET payload=?,order_id='' WHERE id=?", body, e.ID); err != nil {
			t.Fatal(i, err)
		}
	}
	if _, err := raw.Exec("DELETE FROM exec_schema; INSERT INTO exec_schema VALUES(5)"); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec("CREATE TRIGGER crash_upgrade BEFORE INSERT ON exec_schema WHEN NEW.version=6 BEGIN SELECT RAISE(ABORT,'crash'); END"); err != nil {
		t.Fatal(err)
	}
	if reopened, err := store.OpenStore(path, key); err == nil {
		reopened.Close()
		t.Fatal("upgrade survived the injected crash")
	}
	var version, text int
	if err := raw.QueryRow("SELECT max(version) FROM exec_schema").Scan(&version); err != nil || version != 5 {
		t.Fatal("version moved by a failed upgrade", version, err)
	}
	if err := raw.QueryRow("SELECT count(*) FROM exec_event WHERE kind='OrderState' AND typeof(payload)='text' AND order_id=''").Scan(&text); err != nil || text != len(states) {
		t.Fatal("failed upgrade changed events", text, err)
	}
	if _, err := raw.Exec("DROP TRIGGER crash_upgrade"); err != nil {
		t.Fatal(err)
	}
	raw.Close()

	upgraded, err := store.OpenStore(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer upgraded.Close()
	var blobs, texts, unlabelled int
	upgraded.Db.QueryRow("SELECT count(*) FROM exec_event WHERE kind='OrderState' AND typeof(payload)='blob'").Scan(&blobs)
	upgraded.Db.QueryRow("SELECT count(*) FROM exec_event WHERE kind='OrderState' AND typeof(payload)='text'").Scan(&texts)
	upgraded.Db.QueryRow("SELECT count(*) FROM exec_event WHERE kind='OrderState' AND order_id<>?", order.ID).Scan(&unlabelled)
	if blobs != len(states)-1 || texts != 1 || unlabelled != 0 {
		t.Fatal("migration did not rewrite exactly the round-tripping rows", blobs, texts, unlabelled)
	}
	again, err := upgraded.EventsAfter(ctx, 0, 100)
	if err != nil || len(again) != len(events) {
		t.Fatal(err, len(again), len(events))
	}
	for i := range events {
		want := string(events[i].Payload)
		if events[i].ID == odd.ID {
			want = want[:len(want)-1] + `,"Extra":1}`
		}
		if string(again[i].Payload) != want {
			t.Fatalf("event %s JSON changed by the upgrade:\n%s\n%s", events[i].ID, want, again[i].Payload)
		}
	}
}
