package entry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
)

const hubHostManifestName = "host-declaration-v1.json"

// hubHostDeclaration is the host's public copy of the declaration the account's ledger is registered with. It has
// no credential field: a reconnecting robot supplies credentials; the host retains the registered ownership and
// universe even when the robot that declared them is offline.
//
// The ledger holds the authoritative record (account.RegistrationRecord, the same JSON); this file is written before
// the ledger changes, so it is never behind the ledger. It binds nothing until the ledger has been bootstrapped: a
// start that fails before that (the balance does not cover the declared capital) replaces it at the next start. When
// the file and the ledger's record differ, the ledger wins and the file is rewritten from it.
type hubHostDeclaration struct {
	Version int
	// Revision counts the amendments of the registration; 1 is the declaration the account was created with.
	Revision    int64
	Account     ledger.AccountKey
	Env         string
	Exchange    string
	Instruments []venue.BanexgInstrument
	Markets     map[string]HubInstrumentMarket `json:",omitempty"`
	Capital     map[ledger.StrategyID]dnum.Dec
	// AccountCapital is the account capital the robot declares (zero = none).
	AccountCapital                     dnum.Dec
	Risk                               ledger.PortfolioRisk
	Takeover                           ledger.StrategyID
	PaperCash, PaperFee, PaperSlippage dnum.Dec
	PositionMode                       string `json:",omitempty"`
	PaperFunding                       string `json:",omitempty"`
}

func hubAccountDirectory(root string, key ledger.AccountKey) string {
	body, _ := json.Marshal(key)
	return filepath.Join(root, fmt.Sprintf("%x", sha256.Sum256(body)))
}

// hubLedgerPath is the execution ledger of a Hub account.
func hubLedgerPath(root string, key ledger.AccountKey) string {
	return filepath.Join(hubAccountDirectory(root, key), "ledger.db")
}

func (d hubHostDeclaration) config() HubAccountConfig {
	return HubAccountConfig{Exchange: d.Exchange, Instruments: d.Instruments, Markets: d.Markets, Capital: d.Capital, AccountCapital: d.AccountCapital, Risk: d.Risk, Takeover: d.Takeover, PaperCash: d.PaperCash, PaperFee: d.PaperFee, PaperSlippage: d.PaperSlippage, PositionMode: d.PositionMode, PaperFunding: d.PaperFunding}
}

func newHubHostDeclaration(request hub.HubAccountRegistration, c HubAccountConfig, revision int64) hubHostDeclaration {
	return hubHostDeclaration{Version: 1, Revision: revision, Account: request.Account, Env: request.Env, Exchange: c.Exchange, Instruments: c.Instruments, Markets: c.Markets, Capital: c.Capital, AccountCapital: c.AccountCapital, Risk: c.Risk, Takeover: c.Takeover, PaperCash: c.PaperCash, PaperFee: c.PaperFee, PaperSlippage: c.PaperSlippage, PositionMode: c.PositionMode, PaperFunding: c.PaperFunding}
}

// decodeHubHostDeclaration parses a declaration body and checks it belongs to the account.
func decodeHubHostDeclaration(body []byte, request hub.HubAccountRegistration) (hubHostDeclaration, error) {
	var declaration hubHostDeclaration
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&declaration); err != nil {
		return declaration, fmt.Errorf("hub: invalid host declaration: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return declaration, errors.New("hub: trailing host declaration data")
	}
	if declaration.Version != 1 || declaration.Account != request.Account || declaration.Env != request.Env {
		return declaration, errors.New("hub: host declaration identity mismatch")
	}
	return declaration, nil
}

// readHubHostDeclaration reads the declaration file of the account; os.ErrNotExist when there is none.
func readHubHostDeclaration(root string, request hub.HubAccountRegistration) (hubHostDeclaration, error) {
	path := filepath.Join(hubAccountDirectory(root, request.Account), hubHostManifestName)
	info, err := os.Lstat(path)
	if err != nil {
		return hubHostDeclaration{}, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return hubHostDeclaration{}, errors.New("hub: host declaration must be a private regular file")
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return hubHostDeclaration{}, err
	}
	return decodeHubHostDeclaration(body, request)
}

// writeHubHostDeclaration atomically replaces the declaration file: a fsynced private temporary file is renamed
// over it and the directory entry is synced, so a crash leaves the old or the new file, never a partial one.
func writeHubHostDeclaration(root string, request hub.HubAccountRegistration, declaration hubHostDeclaration) error {
	directory := hubAccountDirectory(root, request.Account)
	if err := os.MkdirAll(directory, 0700); err != nil {
		return err
	}
	body, err := json.Marshal(declaration)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(directory, ".host-declaration-*")
	if err != nil {
		return err
	}
	temporary := file.Name()
	defer os.Remove(temporary)
	if _, err = file.Write(body); err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	if err := os.Rename(temporary, filepath.Join(directory, hubHostManifestName)); err != nil {
		return err
	}
	return syncHubDirectories(directory)
}

// syncHubDirectories syncs the account directory and its parent (a newly created account directory's entry).
func syncHubDirectories(directory string) error {
	for _, path := range []string{directory, filepath.Dir(directory)} {
		dir, err := os.Open(path)
		if err != nil {
			return err
		}
		if err := errors.Join(dir.Sync(), dir.Close()); err != nil {
			return err
		}
	}
	return nil
}

// removeHubHostDeclaration drops the declaration of an account whose ledger was never bootstrapped.
func removeHubHostDeclaration(root string, request hub.HubAccountRegistration) error {
	err := os.Remove(filepath.Join(hubAccountDirectory(root, request.Account), hubHostManifestName))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncHubDirectories(hubAccountDirectory(root, request.Account))
}

// loadHubHostDeclaration prepares the account directory (private, created on first use) and reads the declaration
// file when there is one (nil when there is none). It decides nothing about the declaration: whether it binds is the
// ledger's state (hubSession.openRegistration).
func loadHubHostDeclaration(ctx context.Context, root string, request hub.HubAccountRegistration, incoming HubAccountConfig) (*hubHostDeclaration, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	directory := hubAccountDirectory(root, request.Account)
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(directory)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("hub: account declaration directory must be private")
	}
	declaration, err := readHubHostDeclaration(root, request)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	// Run normal validation on the full declaration, using only this request's ephemeral credentials: a corrupt or
	// partial declaration cannot weaken risk.
	checked := declaration.config()
	checked.Credential = incoming.Credential
	restored := request
	if restored.Configuration, err = json.Marshal(checked); err != nil {
		return nil, err
	}
	if _, err = decodeHubAccountConfig(restored); err != nil {
		return nil, err
	}
	return &declaration, nil
}
