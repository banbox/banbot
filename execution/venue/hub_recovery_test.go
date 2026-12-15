package venue

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/banbox/banbot/execution/hub"
)

func TestHubRestartRecordsUnprotectedAccountWithoutPersistingCredentials(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "accounts.json")
	var calls, closed atomic.Int32
	factory := func(_ context.Context, request hub.HubAccountRegistration) (hub.HubAccountBinding, error) {
		calls.Add(1)
		return hubTestBinding(t, request.Account, &closed), nil
	}
	h, err := hub.NewHubWithRecovery(factory, path)
	if err != nil {
		t.Fatal(err)
	}
	request := hubTestRegistration()
	if err := h.Register(ctx, request); err != nil {
		t.Fatal(err)
	}
	states, err := h.RecoveryStatuses(ctx)
	if err != nil || len(states) != 1 || states[0].State != hub.HubAccountActive {
		t.Fatalf("active account: %+v %v", states, err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || strings.Contains(string(data), "never-echo-this") || strings.Contains(string(data), "capital") || strings.Contains(string(data), "api_key") {
		t.Fatalf("registry leaked registration: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("registry permissions: %v %v", info, err)
	}
	h, err = hub.NewHubWithRecovery(factory, path)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	states, err = h.RecoveryStatuses(ctx)
	if err != nil || len(states) != 1 || states[0].State != hub.HubWaitingAuthentication || states[0].Account != request.Account || calls.Load() != 1 {
		t.Fatalf("offline robot recovery silently active: %+v %v calls=%d", states, err, calls.Load())
	}
	if _, err := h.Snapshot(ctx, request.Account); err == nil {
		t.Fatal("unauthenticated recovery exposed an active account")
	}
	if err := h.Register(ctx, request); err != nil {
		t.Fatal(err)
	}
	states, err = h.RecoveryStatuses(ctx)
	if err != nil || states[0].State != hub.HubAccountActive || calls.Load() != 2 {
		t.Fatalf("reauthentication failed: %+v %v", states, err)
	}
}

func TestHubRecoveryRetainsFailedInitializationAndFencesEnvironment(t *testing.T) {
	root := t.TempDir()
	_ = os.Chmod(root, 0700)
	path := filepath.Join(root, "accounts.json")
	var calls int
	factory := func(context.Context, hub.HubAccountRegistration) (hub.HubAccountBinding, error) {
		calls++
		return hub.HubAccountBinding{}, errors.New("private credential error")
	}
	h, err := hub.NewHubWithRecovery(factory, path)
	if err != nil {
		t.Fatal(err)
	}
	request := hubTestRegistration()
	if err := h.Register(context.Background(), request); err == nil {
		t.Fatal("failed initialization accepted")
	}
	_ = h.Close()
	h, err = hub.NewHubWithRecovery(factory, path)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	rows, err := h.RecoveryStatuses(context.Background())
	if err != nil || len(rows) != 1 || rows[0].State != hub.HubWaitingAuthentication {
		t.Fatalf("failed initialization recovery lost: %+v %v", rows, err)
	}
	request.Env = "prod"
	if err := h.Register(context.Background(), request); err == nil || calls != 1 {
		t.Fatal("recovered identity changed environment or reached factory")
	}
}

func TestHubRecoveryRejectsUnsafeOrCorruptRegistry(t *testing.T) {
	root := t.TempDir()
	_ = os.Chmod(root, 0700)
	factory := func(context.Context, hub.HubAccountRegistration) (hub.HubAccountBinding, error) {
		t.Fatal("invalid registry opened private account")
		return hub.HubAccountBinding{}, nil
	}
	path := filepath.Join(root, "accounts.json")
	for _, data := range []string{"not-json", "null", `[{"Account":{},"Env":"prod"}]`} {
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		h, err := hub.NewHubWithRecovery(factory, path)
		if err == nil {
			_ = h.Close()
			t.Fatalf("accepted corrupt registry %s", data)
		}
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if h, err := hub.NewHubWithRecovery(factory, path); err == nil {
		_ = h.Close()
		t.Fatal("accepted readable registry")
	}
	_ = os.Remove(path)
	if err := os.Symlink(filepath.Join(root, "missing"), path); err != nil {
		t.Fatal(err)
	}
	if h, err := hub.NewHubWithRecovery(factory, path); err == nil {
		_ = h.Close()
		t.Fatal("accepted symlink registry")
	}
}

func TestHubRecoveryPersistenceFailurePreventsAccountStartup(t *testing.T) {
	root := t.TempDir()
	_ = os.Chmod(root, 0700)
	path := filepath.Join(root, "accounts.json")
	h, err := hub.NewHubWithRecovery(func(context.Context, hub.HubAccountRegistration) (hub.HubAccountBinding, error) {
		t.Fatal("factory ran before recovery obligation was durable")
		return hub.HubAccountBinding{}, nil
	}, path)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := h.Register(context.Background(), hubTestRegistration()); err == nil {
		t.Fatal("accepted account without durable recovery registry")
	}
	states, err := h.RecoveryStatuses(context.Background())
	if err != nil || len(states) != 0 {
		t.Fatalf("failed persistence admitted account: %+v %v", states, err)
	}
}

func TestHubRecoveryStatusOverRPC(t *testing.T) {
	root := t.TempDir()
	_ = os.Chmod(root, 0700)
	path := filepath.Join(root, "accounts.json")
	var closed atomic.Int32
	factory := func(_ context.Context, request hub.HubAccountRegistration) (hub.HubAccountBinding, error) {
		return hubTestBinding(t, request.Account, &closed), nil
	}
	h, err := hub.NewHubWithRecovery(factory, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Register(context.Background(), hubTestRegistration()); err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	h, err = hub.NewHubWithRecovery(factory, path)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	socket := hubTestSocket(t)
	server, err := hub.ListenHubUnix(socket, h)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client := hub.NewHubClient(socket)
	defer client.Close()
	rows, err := client.RecoveryStatuses(context.Background())
	if err != nil || len(rows) != 1 || rows[0].State != hub.HubWaitingAuthentication {
		t.Fatalf("RPC hid offline protection gap: %+v %v", rows, err)
	}
}

// Several processes of one data directory each host a Hub over one registry file: an obligation one of them
// remembers is never lost to another's later write, whatever view of the file that one loaded at start.
func TestHubRecoveryRegistrySharedByConcurrentHostsLosesNothing(t *testing.T) {
	root := t.TempDir()
	_ = os.Chmod(root, 0700)
	path := filepath.Join(root, "accounts.json")
	refuse := func(context.Context, hub.HubAccountRegistration) (hub.HubAccountBinding, error) {
		return hub.HubAccountBinding{}, errors.New("stop after the obligation is durable")
	}
	registration := func(i int) hub.HubAccountRegistration {
		request := hubTestRegistration()
		request.Account.Account = fmt.Sprintf("account-%d", i)
		return request
	}
	// every host opens the (still empty) registry first: each holds a stale view when it writes
	const hosts = 16
	var opened []*hub.Hub
	for i := 0; i < hosts; i++ {
		h, err := hub.NewHubWithRecovery(refuse, path)
		if err != nil {
			t.Fatal(err)
		}
		opened = append(opened, h)
	}
	var wg sync.WaitGroup
	for i, h := range opened {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// the refused start is expected: the obligation is what is under test
			_ = h.Register(context.Background(), registration(i))
		}()
	}
	wg.Wait()
	for _, h := range opened {
		_ = h.Close()
	}
	late, err := hub.NewHubWithRecovery(refuse, path)
	if err != nil {
		t.Fatal(err)
	}
	defer late.Close()
	rows, err := late.RecoveryStatuses(context.Background())
	if err != nil || len(rows) != hosts {
		t.Fatalf("%d obligations survived of %d: %v", len(rows), hosts, err)
	}
	// a host that opened before the others wrote still sees what they wrote once it writes
	for i := range hosts {
		found := false
		for _, row := range rows {
			found = found || row.Account.Account == fmt.Sprintf("account-%d", i)
		}
		if !found {
			t.Fatalf("account-%d was lost", i)
		}
	}
}
