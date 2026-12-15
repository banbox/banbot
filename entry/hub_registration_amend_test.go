package entry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/banbox/banbot/config"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
)

// hubRegFixture is a Hub account host built from the production pieces (planHubDeclaration, registerHubAccount,
// amendHubRegistration, hubAdditionalRegistration) over a durable paper venue and a ledger file, with the market
// stream replaced by fixed quotes. start/stop it as often as a test needs; the account directory persists.
type hubRegFixture struct {
	t      *testing.T
	root   string
	prices map[string]dnum.Dec
	// failBefore, when set, makes start fail at that step after the declaration has been written: the crash points
	// of the ordering tests
	hook  func(step string) error
	paper *venue.PaperAdapter
	// extra, when set, makes the venue a real one as far as the ledger can tell (it is not a simulated venue) whose
	// settled cash is the paper cash plus *extra: an external deposit (positive) or withdrawal (negative)
	extra *dnum.Dec
}

// offsetVenue is a paper venue seen as a real one: AsSimulated does not accept it, its cash carries an external transfer.
type offsetVenue struct {
	*venue.PaperAdapter
	extra *dnum.Dec
}

func (o offsetVenue) Snapshot(ctx context.Context) (ledger.VenueSnapshot, error) {
	snapshot, err := o.PaperAdapter.Snapshot(ctx)
	if err != nil {
		return snapshot, err
	}
	cash, err := dnum.NewFromString(snapshot.Cash)
	if err != nil {
		return snapshot, err
	}
	snapshot.Cash = cash.Add(*o.extra).String()
	return snapshot, nil
}

func newHubRegFixture(t *testing.T) *hubRegFixture {
	t.Helper()
	return &hubRegFixture{t: t, root: t.TempDir(), prices: map[string]dnum.Dec{"BTC": dnum.NewFromInt(100), "ETH": dnum.NewFromInt(100)}}
}

func (f *hubRegFixture) request(c HubAccountConfig) hub.HubAccountRegistration {
	request, _ := hubConfigFixture()
	return hostManifestRequest(request, c)
}

// openLedger opens the account's ledger the way a host does, without registering anything.
func (f *hubRegFixture) openLedger(request hub.HubAccountRegistration, c HubAccountConfig) (*account.SharedAccount, func()) {
	f.t.Helper()
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(request.Account)
	if err != nil {
		f.t.Fatal(err)
	}
	paper, err := venue.NewDurablePaperAdapter(c.PaperCash, c.PaperFee, c.PaperSlippage, venue.PaperBidAsk)
	if err != nil {
		f.t.Fatal(err)
	}
	directory := hubAccountDirectory(f.root, request.Account)
	if err := os.MkdirAll(directory, 0700); err != nil {
		f.t.Fatal(err)
	}
	service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{StorePath: filepath.Join(directory, "ledger.db"), SenderLeaseDir: filepath.Join(f.root, "leases"), Adapter: paper, AuthoritativeSnapshot: true})
	if err != nil {
		registry.Close()
		f.t.Fatal(err)
	}
	return service, func() { registry.Close(); _ = service.Close() }
}

func (f *hubRegFixture) start(ctx context.Context, c HubAccountConfig) (hub.HubAccountBinding, error) {
	return f.factory()(ctx, f.request(c))
}

func (f *hubRegFixture) factory() hub.HubAccountFactory {
	return func(ctx context.Context, request hub.HubAccountRegistration) (hub.HubAccountBinding, error) {
		incoming, err := decodeHubAccountConfig(request)
		if err != nil {
			return hub.HubAccountBinding{}, err
		}
		plan, err := planHubDeclaration(ctx, f.root, request, incoming)
		if err != nil {
			return hub.HubAccountBinding{}, err
		}
		c := plan.Config
		var registry account.AccountRegistry
		owner, err := registry.Acquire(request.Account)
		if err != nil {
			return hub.HubAccountBinding{}, err
		}
		paper, err := venue.NewDurablePaperAdapter(c.PaperCash, c.PaperFee, c.PaperSlippage, venue.PaperBidAsk)
		if err != nil {
			return hub.HubAccountBinding{}, err
		}
		paper.Amendable()
		var adapter ledger.ExecutionAdapter = paper
		if f.extra != nil {
			adapter = offsetVenue{paper, f.extra}
		}
		service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{StorePath: filepath.Join(hubAccountDirectory(f.root, request.Account), "ledger.db"), SenderLeaseDir: filepath.Join(f.root, "leases"), Adapter: adapter, AuthoritativeSnapshot: true})
		if err != nil {
			registry.Close()
			return hub.HubAccountBinding{}, err
		}
		shutdown := func() error { registry.Close(); return service.Close() }
		borrow := service.Borrow()
		defer borrow.Release()
		failed := func(err error) (hub.HubAccountBinding, error) {
			_ = shutdown()
			return hub.HubAccountBinding{}, err
		}
		registered, revision, err := registerHubAccount(ctx, borrow, f.root, request, plan)
		if err != nil {
			return failed(err)
		}
		if err := borrow.RecoverPersisted(ctx); err != nil {
			return failed(err)
		}
		if f.hook != nil {
			if err := f.hook("before-amend"); err != nil {
				return failed(err)
			}
		}
		if registered != nil {
			if _, err := amendHubRegistration(ctx, borrow, f.root, request, *registered, revision, plan.Incoming, registrationBind); err != nil {
				return failed(err)
			}
		}
		if f.hook != nil {
			if err := f.hook("after-amend"); err != nil {
				return failed(err)
			}
		}
		if err := syncHubRegistrationAudit(ctx, borrow, hubAccountDirectory(f.root, request.Account)); err != nil {
			return failed(err)
		}
		if err := borrow.Reconcile("startup", 2); err != nil {
			return failed(err)
		}
		var instruments []ledger.Instrument
		for _, unit := range c.Instruments {
			instruments = append(instruments, unit.Instrument)
		}
		if err := borrow.RegisterAccountQuotes(instruments, func(_ context.Context, id string, now int64) (ledger.VisibleQuote, error) {
			price := f.prices[id]
			return ledger.VisibleQuote{Bid: price, Ask: price, AtMS: now, ReceivedMS: now, ValidUntilMS: now + 60000, Bar: now}, nil
		}, nil); err != nil {
			return failed(err)
		}
		strategies := map[ledger.StrategyID]bool{}
		for id := range c.Capital {
			strategies[id] = true
		}
		if err := borrow.ValidateAccountBindings(strategies); err != nil {
			return failed(err)
		}
		binding := hub.HubAccountBinding{Account: service, Shutdown: shutdown, RegisterAdditional: hubAdditionalRegistration(f.root, service)}
		f.paper = paper
		return binding, nil
	}
}

func (f *hubRegFixture) record(b hub.HubAccountBinding) *account.RegistrationRecord {
	f.t.Helper()
	borrow := b.Account.Borrow()
	defer borrow.Release()
	state, err := borrow.RegistrationState(context.Background())
	if err != nil {
		f.t.Fatal(err)
	}
	return state.Record
}

// restart stops the bound account and starts it with c.
func (f *hubRegFixture) restart(ctx context.Context, b hub.HubAccountBinding, c HubAccountConfig) (hub.HubAccountBinding, error) {
	if err := b.Shutdown(); err != nil {
		f.t.Fatal(err)
	}
	return f.start(ctx, c)
}

func (f *hubRegFixture) snapshot(b hub.HubAccountBinding) ledger.AccountSnapshot {
	f.t.Helper()
	borrow := b.Account.Borrow()
	defer borrow.Release()
	snapshot, err := borrow.Snapshot(context.Background())
	if err != nil {
		f.t.Fatal(err)
	}
	return snapshot
}

// hold opens a position of strategy s in BTC through a pending entry.
func (f *hubRegFixture) hold(b hub.HubAccountBinding, strategy ledger.StrategyID, instrument string) {
	f.t.Helper()
	borrow := b.Account.Borrow()
	defer borrow.Release()
	command := account.PendingCommand{ID: "hold-" + instrument, Strategy: strategy, Lot: ledger.VirtualLotID("lot-" + instrument), Action: account.PendingCreate, Create: &account.PendingCreateSpec{Instrument: instrument, Side: ledger.Buy, QuantitySteps: 10}}
	if _, err := borrow.ApplyPendingCommand(context.Background(), command, 10); err != nil {
		f.t.Fatal(err)
	}
	if snapshot, err := borrow.Snapshot(context.Background()); err != nil || len(snapshot.Lots) == 0 {
		f.t.Fatal("no position opened", snapshot, err)
	}
}

func (f *hubRegFixture) declarationFile(request hub.HubAccountRegistration) hubHostDeclaration {
	f.t.Helper()
	declaration, err := readHubHostDeclaration(f.root, request)
	if err != nil {
		f.t.Fatal(err)
	}
	return declaration
}

func (f *hubRegFixture) auditLines(request hub.HubAccountRegistration) []registrationAudit {
	f.t.Helper()
	body, err := os.ReadFile(filepath.Join(hubAccountDirectory(f.root, request.Account), hubRegistrationAuditName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		f.t.Fatal(err)
	}
	var out []registrationAudit
	for _, line := range bytes.Split(bytes.TrimSpace(body), []byte{'\n'}) {
		if len(line) == 0 {
			continue
		}
		var entry registrationAudit
		if err := json.Unmarshal(line, &entry); err != nil {
			f.t.Fatalf("audit line %q: %v", line, err)
		}
		out = append(out, entry)
	}
	return out
}

func dec(s string) dnum.Dec { return dnum.RequireFromString(s) }

// refusal runs a start that must be refused and returns the typed refusal.
func refusalOf(t *testing.T, err error) *account.RegistrationRefusedError {
	t.Helper()
	var refused *account.RegistrationRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("not a registration refusal: %v", err)
	}
	return refused
}

func refusedFields(refused *account.RegistrationRefusedError) []string {
	var out []string
	for _, c := range refused.Changes {
		out = append(out, c.Field+"/"+c.Rule)
	}
	return out
}

// --- the first start (declaration binds only once the ledger is bootstrapped) ---

// A first start refused for its capital leaves nothing registered: the corrected declaration starts normally.
func TestHubFirstStartRefusedForCapitalLeavesNoRegistration(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, mistyped := hubConfigFixture()
	mistyped.AccountCapital = dec("5000") // the venue holds 1000
	_, err := f.start(ctx, mistyped)
	if !errors.Is(err, account.ErrCapitalExceedsBalance) {
		t.Fatalf("want capital_exceeds_balance, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(hubAccountDirectory(f.root, request.Account), hubHostManifestName)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatal("a failed first start left its declaration behind", statErr)
	}
	corrected := mistyped
	corrected.AccountCapital = dec("800")
	corrected.PaperCash = dec("1500") // and the paper account is declared again too
	bound, err := f.start(ctx, corrected)
	if err != nil {
		t.Fatal("the corrected declaration is refused after one mistake:", err)
	}
	defer bound.Shutdown()
	if record := f.record(bound); record == nil || record.Revision != 1 {
		t.Fatal(record)
	}
	if got := f.snapshot(bound).AccountSettledCash; !got.Equal(dec("1500")) {
		t.Fatal("the corrected paper cash was not taken", got)
	}
	if file := f.declarationFile(request); file.Revision != 1 || !file.AccountCapital.Equal(dec("800")) {
		t.Fatal(file)
	}
}

// A declaration file that a crashed first start left behind (the ledger never got its capital) binds nothing.
func TestHubDeclarationOfUnbootstrappedLedgerBindsNothing(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, c := hubConfigFixture()
	stale := c
	stale.Capital = map[ledger.StrategyID]dnum.Dec{"typo": dec("999")}
	stale.Risk.StrategyGrossLimits = map[ledger.StrategyID]dnum.Dec{"typo": dec("999")}
	stale.Instruments[0].Symbol = "ETH/USDT:USDT"
	if err := writeHubHostDeclaration(f.root, request, newHubHostDeclaration(request, stale, 7)); err != nil {
		t.Fatal(err)
	}
	bound, err := f.start(ctx, c)
	if err != nil {
		t.Fatal("a leftover declaration of an unbootstrapped ledger refused the start:", err)
	}
	defer bound.Shutdown()
	file := f.declarationFile(request)
	if file.Revision != 1 || len(file.Capital) != 1 || !file.Capital["s"].Equal(dec("100")) {
		t.Fatal("the incoming declaration did not replace the leftover", file)
	}
}

// A strategy capital the cash cannot fund is refused the same way: nothing stays registered.
func TestHubFirstStartStrategyCapitalAboveCashLeavesNoRegistration(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, c := hubConfigFixture()
	c.Capital["s"] = dec("2000")
	if _, err := f.start(ctx, c); err == nil {
		t.Fatal("capital above the cash was accepted")
	}
	if _, statErr := os.Stat(filepath.Join(hubAccountDirectory(f.root, request.Account), hubHostManifestName)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatal("declaration left behind", statErr)
	}
	c.Capital["s"] = dec("100")
	bound, err := f.start(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	bound.Shutdown()
}

// --- amendments: every rule, applied and refused ---

type amendCase struct {
	name string
	// initial prepares the declaration the account is created with (nil = the fixture)
	initial func(*HubAccountConfig)
	// holds opens a position of strategy s in BTC before the amendment
	holds  bool
	mutate func(*HubAccountConfig)
	// refused names the "field/rule" of the refusal (empty = the amendment must apply)
	refused string
	// noop: the declaration spells what is registered another way; nothing is amended
	noop bool
	// check inspects the ledger after the amendment applied
	check func(t *testing.T, f *hubRegFixture, b hub.HubAccountBinding)
}

func TestHubRegistrationAmendmentRules(t *testing.T) {
	cases := []amendCase{
		{name: "limit raised with a position held", holds: true, mutate: func(c *HubAccountConfig) {
			c.Risk.MaxVirtualGross = dec("2000")
			c.Risk.MaxAccountMargin = dec("200")
			c.Risk.StrategyGrossLimits["s"] = dec("900")
		}},
		{name: "strategy gross limit lowered flat", mutate: func(c *HubAccountConfig) { c.Risk.StrategyGrossLimits["s"] = dec("300") }},
		{name: "strategy gross limit lowered with a position", holds: true, mutate: func(c *HubAccountConfig) { c.Risk.StrategyGrossLimits["s"] = dec("300") }, refused: "strategy_gross_limit/" + RuleLimitLowered},
		{name: "account limit lowered flat", mutate: func(c *HubAccountConfig) { c.Risk.MaxVirtualGross = dec("900") }},
		{name: "account limit lowered with a position", holds: true, mutate: func(c *HubAccountConfig) { c.Risk.MaxVirtualGross = dec("900") }, refused: "max_virtual_gross/" + RuleLimitLowered},
		{name: "margin rate raised with a position", holds: true, mutate: func(c *HubAccountConfig) { c.Risk.MarginRate = dec("0.2") }, refused: "margin_rate/" + RuleLimitLowered},
		{name: "capital raised with cash", mutate: func(c *HubAccountConfig) { c.Capital["s"] = dec("300") }, check: func(t *testing.T, f *hubRegFixture, b hub.HubAccountBinding) {
			s := f.snapshot(b)
			if !s.SyntheticStrategyCash["s"].Equal(dec("300")) || !s.UnassignedCash.Equal(dec("700")) || !s.AccountSettledCash.Equal(dec("1000")) {
				t.Fatal(s)
			}
		}},
		{name: "capital raised above the unassigned cash", mutate: func(c *HubAccountConfig) { c.Capital["s"] = dec("2000") }, refused: "capital/" + RuleCapitalRaised},
		{name: "capital lowered flat", mutate: func(c *HubAccountConfig) { c.Capital["s"] = dec("40") }, check: func(t *testing.T, f *hubRegFixture, b hub.HubAccountBinding) {
			s := f.snapshot(b)
			if !s.SyntheticStrategyCash["s"].Equal(dec("40")) || !s.UnassignedCash.Equal(dec("960")) {
				t.Fatal(s)
			}
		}},
		{name: "capital lowered with a position", holds: true, mutate: func(c *HubAccountConfig) { c.Capital["s"] = dec("40") }, refused: "capital/" + RuleCapitalLowered},
		{name: "paper cash and account capital raised", initial: func(c *HubAccountConfig) { c.AccountCapital = dec("1000") }, mutate: func(c *HubAccountConfig) {
			c.PaperCash, c.AccountCapital, c.Capital["s"] = dec("1500"), dec("1500"), dec("300")
		}, check: func(t *testing.T, f *hubRegFixture, b hub.HubAccountBinding) {
			s := f.snapshot(b)
			if !s.AccountSettledCash.Equal(dec("1500")) || !s.SyntheticStrategyCash["s"].Equal(dec("300")) || !s.UnassignedCash.Equal(dec("1200")) {
				t.Fatal(s)
			}
		}},
		{name: "paper account capital is a declaration, not compared with a venue balance", initial: func(c *HubAccountConfig) { c.AccountCapital = dec("1000") }, mutate: func(c *HubAccountConfig) { c.AccountCapital = dec("1500") }},
		{name: "account capital lowered", initial: func(c *HubAccountConfig) { c.AccountCapital = dec("1000") }, mutate: func(c *HubAccountConfig) { c.AccountCapital = dec("500") }},
		{name: "paper cash withdrawn from the unassigned cash", mutate: func(c *HubAccountConfig) { c.PaperCash = dec("700") }, check: func(t *testing.T, f *hubRegFixture, b hub.HubAccountBinding) {
			s := f.snapshot(b)
			if !s.AccountSettledCash.Equal(dec("700")) || !s.UnassignedCash.Equal(dec("600")) {
				t.Fatal(s)
			}
		}},
		{name: "paper cash withdrawn beyond the unassigned cash", mutate: func(c *HubAccountConfig) { c.PaperCash = dec("50") }, refused: "paper_cash/" + RulePaperCashChanged},
		{name: "paper fee and slippage flat", mutate: func(c *HubAccountConfig) { c.PaperFee, c.PaperSlippage = dec("0.001"), dec("0.0005") }, check: func(t *testing.T, f *hubRegFixture, b hub.HubAccountBinding) {
			if fee, slip := f.paper.Costs(); !fee.Equal(dec("0.001")) || !slip.Equal(dec("0.0005")) {
				t.Fatal(fee, slip)
			}
		}},
		{name: "paper fee with a position", holds: true, mutate: func(c *HubAccountConfig) { c.PaperFee = dec("0.001") }, refused: "paper_fee/" + RuleAccountSettingChanged},
		{name: "position mode flat", mutate: func(c *HubAccountConfig) { c.PositionMode = "hedge" }},
		{name: "position mode with a position", holds: true, mutate: func(c *HubAccountConfig) { c.PositionMode = "hedge" }, refused: "position_mode/" + RuleAccountSettingChanged},
		{name: "unset position mode equals the default", initial: func(c *HubAccountConfig) { c.PositionMode = "oneway" }, holds: true, noop: true, mutate: func(c *HubAccountConfig) { c.PositionMode = "" }},
		{name: "paper funding flat", mutate: func(c *HubAccountConfig) { c.PaperFunding = "explicit-zero" }},
		{name: "paper funding with a position", holds: true, mutate: func(c *HubAccountConfig) { c.PaperFunding = "explicit-zero" }, refused: "paper_funding/" + RuleAccountSettingChanged},
		{name: "leverage flat", mutate: func(c *HubAccountConfig) {
			c.Instruments = slicesCloneHubUnits(c.Instruments)
			c.Instruments[0].Leverage = 10
		}},
		{name: "leverage with a position in the instrument", holds: true, mutate: func(c *HubAccountConfig) {
			c.Instruments = slicesCloneHubUnits(c.Instruments)
			c.Instruments[0].Leverage = 10
		}, refused: "leverage/" + RuleLeverageChanged},
		{name: "instrument added with a position elsewhere", holds: true, mutate: func(c *HubAccountConfig) {
			eth := c.Instruments[0]
			eth.Symbol, eth.Instrument.ID = "ETH/USDT:USDT", "ETH"
			c.Instruments = append(slicesCloneHubUnits(c.Instruments), eth)
		}, check: func(t *testing.T, f *hubRegFixture, b hub.HubAccountBinding) {
			if file := f.declarationFile(hub.HubAccountRegistration{Account: ledgerKeyOfFixture(), Env: "dry_run"}); len(file.Instruments) != 2 {
				t.Fatal(file.Instruments)
			}
		}},
		{name: "instrument descriptor changed", mutate: func(c *HubAccountConfig) {
			c.Instruments = slicesCloneHubUnits(c.Instruments)
			c.Instruments[0].Instrument.PriceTick = dec("0.5")
		}, refused: "instruments/" + RuleInstrumentChanged},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newHubRegFixture(t)
			request, initial := hubConfigFixture()
			if tc.initial != nil {
				tc.initial(&initial)
			}
			bound, err := f.start(ctx, initial)
			if err != nil {
				t.Fatal(err)
			}
			if tc.holds {
				f.hold(bound, "s", "BTC")
			}
			before := f.snapshot(bound)
			beforeFile := f.declarationFile(request)
			changed := cloneRegistration(initial)
			tc.mutate(&changed)
			restarted, err := f.restart(ctx, bound, changed)
			if tc.refused != "" {
				refused := refusalOf(t, err)
				if !slices.Contains(refusedFields(refused), tc.refused) {
					t.Fatalf("refused %v, want %s", refusedFields(refused), tc.refused)
				}
				for _, c := range refused.Changes {
					if c.Reason == "" || c.Registered == "" && c.Declared == "" {
						t.Fatalf("a refusal must say why and with what values: %+v", c)
					}
				}
				// nothing changed: the registration, the file and the money are the old ones
				back, err := f.start(ctx, initial)
				if err != nil {
					t.Fatal("the account does not start with its registered declaration after a refusal:", err)
				}
				defer back.Shutdown()
				if record := f.record(back); record.Revision != 1 {
					t.Fatal("a refused amendment advanced the revision", record)
				}
				if file := f.declarationFile(request); file.Revision != 1 || !sameHubHostDeclaration(file, beforeFile) {
					t.Fatal("a refused amendment left its declaration behind", file)
				}
				if after := f.snapshot(back); !after.AccountSettledCash.Equal(before.AccountSettledCash) || !after.UnassignedCash.Equal(before.UnassignedCash) || !after.SyntheticStrategyCash["s"].Equal(before.SyntheticStrategyCash["s"]) {
					t.Fatal("a refused amendment moved money", after, before)
				}
				if len(f.auditLines(request)) != 0 {
					t.Fatal("a refused amendment was audited")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer restarted.Shutdown()
			if tc.noop {
				if record := f.record(restarted); record.Revision != 1 || len(f.auditLines(request)) != 0 {
					t.Fatal("a respelled default was amended", record)
				}
				return
			}
			if record := f.record(restarted); record.Revision != 2 {
				t.Fatal("an applied amendment is revision 2", record)
			}
			if file := f.declarationFile(request); file.Revision != 2 {
				t.Fatal(file)
			}
			audit := f.auditLines(request)
			if len(audit) != 1 || audit[0].Revision != 2 || audit[0].By != "unknown" && audit[0].By != changed.Origin || len(audit[0].Changes) == 0 {
				t.Fatal("audit", audit)
			}
			for _, c := range audit[0].Changes {
				if c.Verdict != account.VerdictApplied || c.Rule == "" {
					t.Fatal(c)
				}
			}
			if tc.check != nil {
				tc.check(t, f, restarted)
			}
			// the same declaration again changes nothing
			again, err := f.restart(ctx, restarted, changed)
			if err != nil {
				t.Fatal("the amended declaration does not start again:", err)
			}
			defer again.Shutdown()
			if record := f.record(again); record.Revision != 2 || len(f.auditLines(request)) != 1 {
				t.Fatal("a restart applied the amendment twice", record)
			}
		})
	}
}

func ledgerKeyOfFixture() ledger.AccountKey {
	request, _ := hubConfigFixture()
	return request.Account
}

// A paper fee change survives a restart: the journal replays the old fills with the old fee and the new ones after.
func TestHubPaperCostsAmendmentIsJournaled(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	_, initial := hubConfigFixture()
	bound, err := f.start(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	f.hold(bound, "s", "BTC") // a fill at the old (zero) fee
	oldCash := f.snapshot(bound).AccountSettledCash
	if err := bound.Shutdown(); err != nil {
		t.Fatal(err)
	}
	// the position stops the change; the registration stays what it was
	changed := cloneRegistration(initial)
	changed.PaperFee = dec("0.001")
	if _, err := f.start(ctx, changed); err == nil {
		t.Fatal("a fee change with a position was applied")
	}
	bound, err = f.start(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	if got := f.snapshot(bound).AccountSettledCash; !got.Equal(oldCash) {
		t.Fatal("replay changed the cash", got, oldCash)
	}
	bound.Shutdown()
	// a flat account takes the fee, and a restart replays the journal across the change
	f2 := newHubRegFixture(t)
	flat, err := f2.start(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	flat, err = f2.restart(ctx, flat, changed)
	if err != nil {
		t.Fatal(err)
	}
	f2.hold(flat, "s", "BTC")
	cash := f2.snapshot(flat).AccountSettledCash
	flat, err = f2.restart(ctx, flat, changed)
	if err != nil {
		t.Fatal("the journal does not replay across a cost change:", err)
	}
	defer flat.Shutdown()
	if got := f2.snapshot(flat).AccountSettledCash; !got.Equal(cash) {
		t.Fatal(got, cash)
	}
	if fee, _ := f2.paper.Costs(); !fee.Equal(dec("0.001")) {
		t.Fatal("the replayed venue lost its fee", fee)
	}
	if !cash.LessThan(dec("1000")) {
		t.Fatal("the fill after the change paid no fee", cash)
	}
}

// Instruments: adding is always applied; removing needs the account idle in it and a declaration of the whole account.
func TestHubRegistrationInstrumentRemoval(t *testing.T) {
	ctx := context.Background()
	eth := func(c HubAccountConfig) venue.BanexgInstrument {
		unit := c.Instruments[0]
		unit.Symbol, unit.Instrument.ID = "ETH/USDT:USDT", "ETH"
		return unit
	}
	t.Run("idle instrument is removed", func(t *testing.T) {
		f := newHubRegFixture(t)
		request, initial := hubConfigFixture()
		initial.Instruments = append(initial.Instruments, eth(initial))
		bound, err := f.start(ctx, initial)
		if err != nil {
			t.Fatal(err)
		}
		f.hold(bound, "s", "BTC")
		smaller := cloneRegistration(initial)
		smaller.Instruments = smaller.Instruments[:1]
		restarted, err := f.restart(ctx, bound, smaller)
		if err != nil {
			t.Fatal("an instrument without position was not removed:", err)
		}
		defer restarted.Shutdown()
		if file := f.declarationFile(request); len(file.Instruments) != 1 || file.Instruments[0].Instrument.ID != "BTC" {
			t.Fatal(file.Instruments)
		}
		audit := f.auditLines(request)
		if len(audit) != 1 || audit[0].Changes[0].Rule != RuleInstrumentRemoved || audit[0].Changes[0].Subject != "ETH/USDT:USDT" {
			t.Fatal(audit)
		}
	})
	t.Run("instrument with a position is kept", func(t *testing.T) {
		f := newHubRegFixture(t)
		_, initial := hubConfigFixture()
		initial.Instruments = append(initial.Instruments, eth(initial))
		bound, err := f.start(ctx, initial)
		if err != nil {
			t.Fatal(err)
		}
		f.hold(bound, "s", "ETH")
		smaller := cloneRegistration(initial)
		smaller.Instruments = smaller.Instruments[:1]
		_, err = f.restart(ctx, bound, smaller)
		refused := refusalOf(t, err)
		if len(refused.Changes) != 1 || refused.Changes[0].Rule != RuleInstrumentRemoved || refused.Changes[0].Subject != "ETH/USDT:USDT" || !strings.Contains(refused.Changes[0].Reason, "ETH") {
			t.Fatal(refused)
		}
	})
	t.Run("a subset declaration does not remove", func(t *testing.T) {
		f := newHubRegFixture(t)
		request, initial := hubConfigFixture()
		initial.Instruments = append(initial.Instruments, eth(initial))
		bound, err := f.start(ctx, initial)
		if err != nil {
			t.Fatal(err)
		}
		if err := bound.RegisterAdditional(ctx, f.request(withStrategy(initial, "second", "200", "500", initial.Instruments[:1]))); err != nil {
			t.Fatal(err)
		}
		// the second robot restarts the Hub: it names its own strategy and one instrument only
		subset := withStrategy(initial, "second", "200", "500", initial.Instruments[:1])
		subset.Capital = map[ledger.StrategyID]dnum.Dec{"second": dec("200")}
		subset.Risk.StrategyGrossLimits = map[ledger.StrategyID]dnum.Dec{"second": dec("500")}
		restarted, err := f.restart(ctx, bound, subset)
		if err != nil {
			t.Fatal(err)
		}
		defer restarted.Shutdown()
		if file := f.declarationFile(request); len(file.Instruments) != 2 || len(file.Capital) != 2 {
			t.Fatal("a robot that does not name the whole account shrank its universe", file)
		}
	})
}

func withStrategy(c HubAccountConfig, id string, capital, limit string, instruments []venue.BanexgInstrument) HubAccountConfig {
	out := cloneRegistration(c)
	out.Capital[ledger.StrategyID(id)] = dec(capital)
	out.Risk.StrategyGrossLimits[ledger.StrategyID(id)] = dec(limit)
	out.Instruments = slicesCloneHubUnits(instruments)
	return out
}

// A declaration that does not name every registered strategy cannot change what the strategies share; a Hub that
// already holds the account refuses account-level changes and admits the strategy-level ones.
func TestHubRegistrationPartialAndLiveDeclarations(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, initial := hubConfigFixture()
	bound, err := f.start(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	// live: strategy capital of the declared strategy is applied
	raised := cloneRegistration(initial)
	raised.Capital["s"] = dec("150")
	if err := bound.RegisterAdditional(ctx, f.request(raised)); err != nil {
		t.Fatal("a strategy capital change on a live Hub:", err)
	}
	if s := f.snapshot(bound); !s.SyntheticStrategyCash["s"].Equal(dec("150")) || !s.UnassignedCash.Equal(dec("850")) {
		t.Fatal(s)
	}
	// live: an account-level change is refused as hub_busy and names the field
	busy := cloneRegistration(raised)
	busy.Risk.MaxVirtualGross = dec("5000")
	err = bound.RegisterAdditional(ctx, f.request(busy))
	refused := refusalOf(t, err)
	if len(refused.Changes) != 1 || refused.Changes[0].Rule != RuleHubBusy || refused.Changes[0].Field != "max_virtual_gross" {
		t.Fatal(refused)
	}
	// live: a new instrument needs the Hub to bind the account
	more := cloneRegistration(raised)
	more.Instruments = append(more.Instruments, venue.BanexgInstrument{Symbol: "ETH/USDT:USDT", Instrument: more.Instruments[0].Instrument})
	more.Instruments[1].Instrument.ID = "ETH"
	if err := bound.RegisterAdditional(ctx, f.request(more)); err == nil {
		t.Fatal("an instrument was added to a Hub that holds the account")
	} else if refused := refusalOf(t, err); refused.Changes[0].Rule != RuleHubBusy {
		t.Fatal(refused)
	}
	// bind: a declaration that names another strategy only cannot change account-level fields
	if err := bound.RegisterAdditional(ctx, f.request(withStrategy(initial, "second", "100", "400", initial.Instruments))); err != nil {
		t.Fatal(err)
	}
	partial := withStrategy(initial, "second", "100", "400", initial.Instruments)
	partial.Capital = map[ledger.StrategyID]dnum.Dec{"second": dec("100")}
	partial.Risk.StrategyGrossLimits = map[ledger.StrategyID]dnum.Dec{"second": dec("400")}
	partial.Risk.MaxVirtualGross = dec("500")
	if _, err := f.restart(ctx, bound, partial); err == nil {
		t.Fatal("a partial declaration changed an account limit")
	} else if refused := refusalOf(t, err); refused.Changes[0].Rule != RulePartialDeclaration || refused.Changes[0].Field != "max_virtual_gross" {
		t.Fatal(refused)
	}
	again, err := f.start(ctx, partial2(partial, initial))
	if err != nil {
		t.Fatal(err)
	}
	again.Shutdown()
	if file := f.declarationFile(request); !file.Risk.MaxVirtualGross.Equal(initial.Risk.MaxVirtualGross) {
		t.Fatal(file)
	}
}

// partial2 is the partial declaration with the account limits it shares with the others unchanged.
func partial2(partial, initial HubAccountConfig) HubAccountConfig {
	partial.Risk.MaxVirtualGross = initial.Risk.MaxVirtualGross
	return partial
}

// A strategy the declaration adds joins the account from the unassigned cash, once.
func TestHubRegistrationStrategyAdded(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, initial := hubConfigFixture()
	bound, err := f.start(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	added := withStrategy(initial, "t", "250", "600", initial.Instruments)
	restarted, err := f.restart(ctx, bound, added)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Shutdown()
	s := f.snapshot(restarted)
	if !s.SyntheticStrategyCash["t"].Equal(dec("250")) || !s.UnassignedCash.Equal(dec("650")) {
		t.Fatal(s)
	}
	if file := f.declarationFile(request); len(file.Capital) != 2 || !file.Risk.StrategyGrossLimits["t"].Equal(dec("600")) {
		t.Fatal(file)
	}
	// too much capital for the cash is refused
	greedy := withStrategy(added, "u", "5000", "9000", initial.Instruments)
	if _, err := f.restart(ctx, restarted, greedy); err == nil {
		t.Fatal("a strategy the cash cannot fund was added")
	} else if refused := refusalOf(t, err); refused.Changes[0].Rule != RuleStrategyAdded {
		t.Fatal(refused)
	}
}

// --- crash ordering ---

// The ledger committed the amendment and the process died before the audit mirror and the next start: the start
// converges with nothing applied twice, the audit file catches up.
func TestHubRegistrationCrashAfterLedgerCommitConverges(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, initial := hubConfigFixture()
	bound, err := f.start(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	changed := cloneRegistration(initial)
	changed.Capital["s"] = dec("300")
	f.hook = func(step string) error {
		if step == "after-amend" {
			return errors.New("crash")
		}
		return nil
	}
	if _, err := f.restart(ctx, bound, changed); err == nil || err.Error() != "crash" {
		t.Fatal(err)
	}
	f.hook = nil
	// the audit file never got the entry: the process died first
	if err := os.Remove(filepath.Join(hubAccountDirectory(f.root, request.Account), hubRegistrationAuditName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	// the crash left the file behind the ledger (worst case: it never was ahead)
	if err := writeHubHostDeclaration(f.root, request, newHubHostDeclaration(request, initial, 1)); err != nil {
		t.Fatal(err)
	}
	restarted, err := f.start(ctx, changed)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Shutdown()
	s := f.snapshot(restarted)
	if !s.SyntheticStrategyCash["s"].Equal(dec("300")) || !s.UnassignedCash.Equal(dec("700")) {
		t.Fatal("the amendment was applied twice or not at all", s)
	}
	if record := f.record(restarted); record.Revision != 2 {
		t.Fatal(record)
	}
	if file := f.declarationFile(request); file.Revision != 2 || !file.Capital["s"].Equal(dec("300")) {
		t.Fatal("the ledger did not win over the stale file", file)
	}
	if audit := f.auditLines(request); len(audit) != 1 || audit[0].Revision != 2 {
		t.Fatal("audit did not catch up", audit)
	}
}

// The declaration file was written ahead and the ledger never took the amendment: the next start applies it (the same
// config) or drops it (another config) from the ledger's truth.
func TestHubRegistrationCrashBeforeLedgerCommit(t *testing.T) {
	ctx := context.Background()
	for _, again := range []string{"same", "other"} {
		t.Run(again, func(t *testing.T) {
			f := newHubRegFixture(t)
			request, initial := hubConfigFixture()
			bound, err := f.start(ctx, initial)
			if err != nil {
				t.Fatal(err)
			}
			changed := cloneRegistration(initial)
			changed.Capital["s"] = dec("300")
			f.hook = func(step string) error {
				if step == "before-amend" {
					// the file goes ahead, then the process dies
					if err := writeHubHostDeclaration(f.root, request, newHubHostDeclaration(request, changed, 2)); err != nil {
						return err
					}
					return errors.New("crash")
				}
				return nil
			}
			if _, err := f.restart(ctx, bound, changed); err == nil {
				t.Fatal("no crash")
			}
			f.hook = nil
			next := changed
			want := dec("300")
			if again == "other" {
				next = cloneRegistration(initial)
				next.Capital["s"] = dec("120")
				want = dec("120")
			}
			restarted, err := f.start(ctx, next)
			if err != nil {
				t.Fatal(err)
			}
			defer restarted.Shutdown()
			if s := f.snapshot(restarted); !s.SyntheticStrategyCash["s"].Equal(want) {
				t.Fatal(s)
			}
			if record := f.record(restarted); record.Revision != 2 {
				t.Fatal(record)
			}
			if file := f.declarationFile(request); file.Revision != 2 || !file.Capital["s"].Equal(want) {
				t.Fatal(file)
			}
		})
	}
}

// An amendment the ledger already holds is a no-op even if it is asked for again (a retried registration).
func TestHubRegistrationAmendmentIsIdempotentInTheLedger(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, initial := hubConfigFixture()
	bound, err := f.start(ctx, initial)
	if err != nil {
		t.Fatal(err)
	}
	defer bound.Shutdown()
	record := f.record(bound)
	registered, err := decodeHubHostDeclaration(record.Declaration, request)
	if err != nil {
		t.Fatal(err)
	}
	changed := cloneRegistration(initial)
	changed.Capital["s"] = dec("300")
	plan := diffRegistration(registered.config(), changed, registrationBind)
	next, _ := json.Marshal(newHubHostDeclaration(request, plan.Result, 2))
	amendment := account.RegistrationAmendment{Revision: 2, AtMS: 5, Declaration: next, Audit: json.RawMessage(`{"revision":2}`), Changes: plan.Changes, Declared: plan.Declared, Strategies: plan.strategies, ImportCash: true, CashChange: plan.cashChange}
	borrow := bound.Account.Borrow()
	defer borrow.Release()
	for i := 0; i < 3; i++ {
		if err := borrow.AmendRegistration(ctx, amendment); err != nil {
			t.Fatal(i, err)
		}
	}
	if s := f.snapshot(bound); !s.SyntheticStrategyCash["s"].Equal(dec("300")) || !s.UnassignedCash.Equal(dec("700")) {
		t.Fatal("replayed amendment moved money again", s)
	}
	stale := amendment
	stale.Revision = 5
	if err := borrow.AmendRegistration(ctx, stale); err == nil {
		t.Fatal("a revision gap was accepted")
	}
}

// A partial line left by a crash while appending to the audit file is cut off.
func TestHubRegistrationAuditFileSurvivesPartialLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), hubRegistrationAuditName)
	if err := os.WriteFile(path, []byte("{\"revision\":2}\n{\"revision\":3,\"by\":\"partial"), 0600); err != nil {
		t.Fatal(err)
	}
	last, err := lastAuditRevision(path)
	if err != nil || last != 2 {
		t.Fatal(last, err)
	}
	body, _ := os.ReadFile(path)
	if string(body) != "{\"revision\":2}\n" {
		t.Fatalf("partial line kept: %q", body)
	}
}

// The broker and the takeover owner are the identity of the account: the rules refuse them without looking at state.
func TestHubRegistrationIdentityIsRefusedByTheRules(t *testing.T) {
	_, initial := hubConfigFixture()
	other := cloneRegistration(initial)
	other.Exchange, other.Takeover = "other", "s"
	plan := diffRegistration(initial, other, registrationBind)
	refused := plan.Refused()
	if len(refused) != 2 || refused[0].Rule != RuleIdentityChanged || refused[1].Rule != RuleIdentityChanged {
		t.Fatal(plan.Changes)
	}
	if len(diffRegistration(initial, cloneRegistration(initial), registrationBind).Changes) != 0 {
		t.Fatal("an identical declaration differs from itself")
	}
}

// End to end through the in-process Hub (dry_run): the robot starts and trades, stops, restarts with more capital
// (applied and audited), and a restart with less capital while it holds a position is refused with the typed error.
func TestInProcessHubAmendsCapitalAcrossRestarts(t *testing.T) {
	r := newInprocRun(t, "dry_run", "")
	if err := r.runUntilFilled(r.env()); err != nil {
		t.Fatal(err)
	}
	directory := filepath.Dir(ledgerStorePath(r.spec, "default"))
	read := func() hubHostDeclaration {
		var d hubHostDeclaration
		body, err := os.ReadFile(filepath.Join(directory, hubHostManifestName))
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(body, &d); err != nil {
			t.Fatal(err)
		}
		return d
	}
	if d := read(); d.Revision != 1 {
		t.Fatal(d.Revision)
	}
	restart := func(wallet float64) error {
		r.spec = r.specWith(func(c *config.Config) { c.WalletAmounts = map[string]float64{"USD": wallet} })
		r.filled.Store(false)
		r.fills.Store(0)
		r.jobs.Clear()
		return r.runUntilFilled(r.env())
	}
	// the same declaration again changes nothing
	if err := restart(1000); err != nil {
		t.Fatal(err)
	}
	if d := read(); d.Revision != 1 {
		t.Fatal("an unchanged declaration was amended", d.Revision)
	}
	// more capital: applied at the next start, audited
	if err := restart(1500); err != nil {
		t.Fatal("raised capital was not applied:", err)
	}
	d := read()
	if d.Revision != 2 || !d.AccountCapital.Equal(dec("1500")) {
		t.Fatal(d.Revision, d.AccountCapital)
	}
	lines, err := os.ReadFile(filepath.Join(directory, hubRegistrationAuditName))
	if err != nil || strings.Count(strings.TrimSpace(string(lines)), "\n") != 0 || !strings.Contains(string(lines), RuleAccountCapitalRaised) {
		t.Fatalf("audit: %s %v", lines, err)
	}
	// less capital while the robot holds a position: refused, typed, nothing changed
	err = restart(100)
	var refused *account.RegistrationRefusedError
	if !errors.As(err, &refused) {
		t.Fatal("lowered capital with a position was not refused with the typed error:", err)
	}
	if d := read(); d.Revision != 2 || !d.AccountCapital.Equal(dec("1500")) {
		t.Fatal("a refused change changed the declaration", d.Revision)
	}
	// and the account still starts with its registered declaration
	if err := restart(1500); err != nil {
		t.Fatal(err)
	}
}

// A difference between the venue's cash and the ledger's is booked as a deposit or withdrawal only where nothing
// else can explain it: the account holds no position and no order. Otherwise the capital change is refused and nothing
// is written (the ledger has no tolerance: an unbooked fill, fee or funding payment must stay a mismatch).
func TestHubRegistrationCashGapIsImportedOnlyWhenNothingElseExplainsIt(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name     string
		extra    string
		holds    bool
		refused  bool
		settled  string // ledger settled cash after the start
		assigned string // unassigned cash after the start
	}{
		{name: "deposit with a position open is refused", extra: "200", holds: true, refused: true},
		{name: "withdrawal with a position open is refused", extra: "-200", holds: true, refused: true},
		{name: "deposit while flat is imported", extra: "200", settled: "1200", assigned: "900"},
		{name: "withdrawal while flat is imported", extra: "-200", settled: "800", assigned: "500"},
		{name: "no gap with a position open is applied", extra: "0", holds: true, settled: "1000", assigned: "700"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newHubRegFixture(t)
			request, initial := hubConfigFixture()
			f.extra = new(dnum.Dec)
			*f.extra = dnum.Zero
			bound, err := f.start(ctx, initial)
			if err != nil {
				t.Fatal(err)
			}
			if tc.holds {
				f.hold(bound, "s", "BTC")
			}
			before := f.snapshot(bound)
			*f.extra = dec(tc.extra)
			changed := cloneRegistration(initial)
			changed.Capital["s"] = dec("300")
			restarted, err := f.restart(ctx, bound, changed)
			if tc.refused {
				refused := refusalOf(t, err)
				if len(refused.Changes) != 1 || refused.Changes[0].Rule != RuleCapitalRaised || !strings.Contains(refused.Changes[0].Reason, "unbooked fill") {
					t.Fatal(refused)
				}
				*f.extra = dnum.Zero
				back, err := f.start(ctx, initial)
				if err != nil {
					t.Fatal(err)
				}
				defer back.Shutdown()
				after := f.snapshot(back)
				if !after.AccountSettledCash.Equal(before.AccountSettledCash) || !after.UnassignedCash.Equal(before.UnassignedCash) || f.record(back).Revision != 1 || len(f.auditLines(request)) != 0 {
					t.Fatal("a refused change wrote something", after, before)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer restarted.Shutdown()
			s := f.snapshot(restarted)
			if !s.AccountSettledCash.Equal(dec(tc.settled)) || !s.UnassignedCash.Equal(dec(tc.assigned)) || !s.SyntheticStrategyCash["s"].Equal(dec("300")) {
				t.Fatal(s)
			}
		})
	}
}

// The embedded/managed runtime registers its risk policy before it imports the capital (runtime/exec.go, then
// bringUp). A first start that fails on the capital must not bind the next one to the limits of the failed attempt.
func TestEmbeddedFirstStartFailureLeavesNoPolicyBehind(t *testing.T) {
	ctx := context.Background()
	f := newHubRegFixture(t)
	request, c := hubConfigFixture()
	attempt := func(capital, declared string, margin string) error {
		service, closeAll := f.openLedger(request, c)
		defer closeAll()
		borrow := service.Borrow()
		defer borrow.Release()
		risk := c.Risk
		risk.MaxAccountMargin = dec(margin)
		risk.StrategyGrossLimits = map[ledger.StrategyID]dnum.Dec{"s": dec("500")}
		if err := borrow.RegisterRiskPolicy("shared-risk-v1", risk); err != nil {
			return err
		}
		return borrow.BootstrapDeclaredCapital(ctx, map[ledger.StrategyID]dnum.Dec{"s": dec(capital)}, dec(declared), 1)
	}
	if err := attempt("100", "5000", "100"); !errors.Is(err, account.ErrCapitalExceedsBalance) {
		t.Fatal(err)
	}
	if err := attempt("40", "400", "40"); err != nil {
		t.Fatal("lowering the capital after a failed first start was refused:", err)
	}
	// the capital is booked now: the policy of this start is the registered one
	if err := attempt("40", "400", "90"); err == nil {
		t.Fatal("a booked ledger took other limits")
	}
}
