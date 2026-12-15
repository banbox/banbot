package entry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"sync"
	"time"

	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/hub"
)

// hubRegistrationAuditName is the human-readable mirror of the amendment audit the ledger keeps: one JSON object per
// amendment (registrationAudit), appended after the ledger committed it.
const hubRegistrationAuditName = "registration-audit.jsonl"

// registrationAudit is the audit entry of one amendment: who changed the registration, when, and every field with its
// old and new value. The ledger stores it in the transaction of the amendment; the file mirrors it.
type registrationAudit struct {
	SchemaVersion int                             `json:"schema_version"`
	Revision      int64                           `json:"revision"`
	AtMS          int64                           `json:"at_ms"`
	By            string                          `json:"by"`
	Changes       []accountpkg.RegistrationChange `json:"changes"`
}

// registrationOrigin names who a robot is for the audit: the OS user and the host it runs on.
func registrationOrigin() string {
	name, host := "unknown", "unknown"
	if current, err := user.Current(); err == nil && current.Username != "" {
		name = current.Username
	}
	if h, err := os.Hostname(); err == nil && h != "" {
		host = h
	}
	return name + "@" + host
}

// hubPlan is what a registration asks the host to build: Incoming is the robot's validated declaration, Config what
// the host builds its venue, instruments and paper account from (the registered universe merged with the incoming
// declaration, as it will be once the amendment is applied) and File the declaration file as found.
type hubPlan struct {
	Config   HubAccountConfig
	Incoming HubAccountConfig
	File     *hubHostDeclaration
}

// openHubRegistration decides what the account is registered with and returns it (nil: the ledger has not been
// bootstrapped, so nothing binds and the declaration is the incoming one) with its revision.
//
// The ledger's record is authoritative: the file is rewritten from it when they differ (an earlier start crashed
// between the two), and a ledger that has capital but no record is adopted from the file; a ledger with capital and
// neither is refused, because its owner cannot be inferred. An unbootstrapped ledger takes the incoming declaration
// into the file again at every start, so a start that failed before the capital import never binds a mistake.
func openHubRegistration(ctx context.Context, borrow *accountpkg.SharedAccountBorrow, root string, request hub.HubAccountRegistration, plan hubPlan) (*HubAccountConfig, int64, error) {
	state, err := borrow.RegistrationState(ctx)
	if err != nil {
		return nil, 0, err
	}
	switch {
	case !state.Bootstrapped:
		return nil, 0, writeHubHostDeclaration(root, request, newHubHostDeclaration(request, plan.Incoming, 1))
	case state.Record != nil:
		declaration, err := decodeHubHostDeclaration(state.Record.Declaration, request)
		if err != nil {
			return nil, 0, err
		}
		declaration.Revision = state.Record.Revision
		if plan.File == nil || !sameHubHostDeclaration(*plan.File, declaration) {
			if err := writeHubHostDeclaration(root, request, declaration); err != nil {
				return nil, 0, err
			}
		}
		registered := declaration.config()
		return &registered, declaration.Revision, nil
	case plan.File == nil:
		return nil, 0, errors.New("hub: existing ledger has no initial host declaration; refusing inferred ownership")
	}
	declaration := *plan.File
	declaration.Revision = 1
	body, err := json.Marshal(declaration)
	if err != nil {
		return nil, 0, err
	}
	if err := borrow.AdoptRegistration(ctx, accountpkg.RegistrationRecord{Revision: 1, Declaration: body}); err != nil {
		return nil, 0, err
	}
	if err := writeHubHostDeclaration(root, request, declaration); err != nil {
		return nil, 0, err
	}
	registered := declaration.config()
	return &registered, 1, nil
}

func sameHubHostDeclaration(a, b hubHostDeclaration) bool {
	x, errA := json.Marshal(a)
	y, errB := json.Marshal(b)
	return errA == nil && errB == nil && bytes.Equal(x, y)
}

// registerHubAccount settles the registration of the account, imports the capital of a new ledger and registers the
// risk policy. It returns the registered declaration (nil for a ledger that was just created: the declaration is the
// incoming one) with its revision. The policy follows the capital import, never precedes it: a start refused for its
// capital leaves no limits behind that the corrected declaration would then contradict.
func registerHubAccount(ctx context.Context, borrow *accountpkg.SharedAccountBorrow, root string, request hub.HubAccountRegistration, plan hubPlan) (*HubAccountConfig, int64, error) {
	registered, revision, err := openHubRegistration(ctx, borrow, root, request, plan)
	if err != nil {
		return nil, 0, err
	}
	risk := plan.Incoming.Risk
	if registered != nil {
		risk = registered.Risk
	} else if err := bootstrapHubAccount(ctx, borrow, root, request, plan.Incoming); err != nil {
		return nil, 0, err
	}
	return registered, revision, borrow.RegisterRiskPolicy("hub-v1", risk)
}

// bootstrapHubAccount imports the capital of an unbootstrapped ledger together with its registration record. A
// failed import leaves nothing registered: the declaration file is removed again while the ledger is still empty.
func bootstrapHubAccount(ctx context.Context, borrow *accountpkg.SharedAccountBorrow, root string, request hub.HubAccountRegistration, c HubAccountConfig) error {
	body, err := json.Marshal(newHubHostDeclaration(request, c, 1))
	if err != nil {
		return err
	}
	err = borrow.BootstrapRegistered(ctx, c.Capital, c.AccountCapital, time.Now().UnixMilli(), accountpkg.RegistrationRecord{Revision: 1, Declaration: body})
	if err == nil {
		return nil
	}
	// The import is one transaction; an error is not proof it did not commit. Only a ledger that still has no capital
	// loses its declaration.
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if state, stateErr := borrow.RegistrationState(checkCtx); stateErr == nil && !state.Bootstrapped {
		err = errors.Join(err, removeHubHostDeclaration(root, request))
	}
	return err
}

// amendHubRegistration compares a declaration with the registration and applies the differences the rules allow: it
// refuses the ones they do not with a typed error naming the fields, writes the declaration file ahead of the ledger
// (the file is never behind it), has the ledger apply everything in one transaction together with the new record and
// the audit entry, and mirrors the audit. An amendment the ledger already holds is a no-op, so a start that crashed
// anywhere in between converges and never applies it twice. It returns the declaration the account is registered with.
func amendHubRegistration(ctx context.Context, borrow *accountpkg.SharedAccountBorrow, root string, request hub.HubAccountRegistration, registered HubAccountConfig, revision int64, incoming HubAccountConfig, mode registrationMode) (HubAccountConfig, error) {
	plan := diffRegistration(registered, incoming, mode)
	if len(plan.Changes) == 0 {
		return registered, nil
	}
	if refused := plan.Refused(); len(refused) > 0 {
		return registered, &accountpkg.RegistrationRefusedError{Changes: refused}
	}
	now := time.Now().UnixMilli()
	next := newHubHostDeclaration(request, plan.Result, revision+1)
	declaration, err := json.Marshal(next)
	if err != nil {
		return registered, err
	}
	applied := make([]accountpkg.RegistrationChange, len(plan.Changes))
	for i, c := range plan.Changes {
		c.Verdict, c.Reason = accountpkg.VerdictApplied, ""
		applied[i] = c
	}
	audit, err := json.Marshal(registrationAudit{SchemaVersion: 1, Revision: revision + 1, AtMS: now, By: incoming.byOrUnknown(), Changes: applied})
	if err != nil {
		return registered, err
	}
	amendment := accountpkg.RegistrationAmendment{Revision: revision + 1, AtMS: now, Declaration: declaration, Audit: audit, Changes: plan.Changes, Declared: plan.Declared, Requirements: plan.requirements, Strategies: plan.strategies, DeclaredCapital: plan.declaredCap, CashChange: plan.cashChange, ImportCash: plan.importCash, Paper: plan.paper}
	if plan.policy {
		policy := registrationPolicy(request.Account, plan.Result.Risk)
		amendment.Policy = &policy
	}
	if err := writeHubHostDeclaration(root, request, next); err != nil {
		return registered, err
	}
	if err := borrow.AmendRegistration(ctx, amendment); err != nil {
		// The ledger did not take the amendment (or may not have: then it wins at the next start): the file goes back.
		restore := writeHubHostDeclaration(root, request, newHubHostDeclaration(request, registered, revision))
		return registered, errors.Join(err, restore)
	}
	return plan.Result, syncHubRegistrationAudit(ctx, borrow, hubAccountDirectory(root, request.Account))
}

func (c HubAccountConfig) byOrUnknown() string {
	if c.Origin == "" {
		return "unknown"
	}
	return c.Origin
}

// syncHubRegistrationAudit appends the amendments the ledger holds and the audit file does not.
func syncHubRegistrationAudit(ctx context.Context, borrow *accountpkg.SharedAccountBorrow, directory string) error {
	path := filepath.Join(directory, hubRegistrationAuditName)
	last, err := lastAuditRevision(path)
	if err != nil {
		return err
	}
	entries, err := borrow.RegistrationAudit(ctx, last)
	if err != nil || len(entries) == 0 {
		return err
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		var line bytes.Buffer
		if err := json.Compact(&line, entry); err != nil {
			return errors.Join(err, file.Close())
		}
		line.WriteByte('\n')
		if _, err := file.Write(line.Bytes()); err != nil {
			return errors.Join(err, file.Close())
		}
	}
	return errors.Join(file.Sync(), file.Close())
}

// lastAuditRevision is the revision of the last complete line of the audit file (0 when there is none); a partial
// last line (a crash while appending) is cut off so the next append starts on a clean line.
func lastAuditRevision(path string) (int64, error) {
	body, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if end := bytes.LastIndexByte(body, '\n'); end != len(body)-1 {
		if err := os.Truncate(path, int64(end+1)); err != nil {
			return 0, err
		}
		body = body[:end+1]
	}
	var last int64
	for _, line := range bytes.Split(body, []byte{'\n'}) {
		var entry struct {
			Revision int64 `json:"revision"`
		}
		if len(line) > 0 && json.Unmarshal(line, &entry) == nil && entry.Revision > last {
			last = entry.Revision
		}
	}
	return last, nil
}

// hubAdditionalRegistration handles a robot that registers with an account the Hub already holds. It may add
// strategies and change the capital and gross limit of the strategies it declares; everything else that differs is
// refused (RuleHubBusy), because other robots trade the account: the Hub applies it when it binds the account.
func hubAdditionalRegistration(root string, account *accountpkg.SharedAccount) func(context.Context, hub.HubAccountRegistration) error {
	var mu sync.Mutex
	return func(ctx context.Context, request hub.HubAccountRegistration) error {
		incoming, err := decodeHubAccountConfig(request)
		if err != nil {
			return err
		}
		borrow := account.Borrow()
		defer borrow.Release()
		mu.Lock()
		defer mu.Unlock()
		state, err := borrow.RegistrationState(ctx)
		if err != nil {
			return err
		}
		if state.Record == nil {
			return errors.New("hub: the account has no registration record")
		}
		declaration, err := decodeHubHostDeclaration(state.Record.Declaration, request)
		if err != nil {
			return err
		}
		_, err = amendHubRegistration(ctx, borrow, root, request, declaration.config(), state.Record.Revision, incoming, registrationLive)
		if err != nil {
			return fmt.Errorf("hub: %w", err)
		}
		return nil
	}
}
