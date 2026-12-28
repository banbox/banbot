package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/core"
	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

const HubMaxRequestBytes = 4 << 20

const hubClientTimeout = 30 * time.Second

// ErrHubRequestFailed / ErrHubOperationFailed are the generic, credential-free
// failures a robot sees when the hub is unreachable or its owner operation
// failed (typically a transient exchange/network problem). Callers may retry.
var (
	ErrHubRequestFailed   = accountpkg.ErrHubRequestFailed
	ErrHubOperationFailed = accountpkg.ErrHubOperationFailed
)

// errHubStatusUnknownRoute is a 404 or 400 reply: the Hub does not know the path or the request shape. For
// every other message it is the generic operation failure (ErrHubOperationFailed); a route's `unsupported` types it.
var errHubStatusUnknownRoute = fmt.Errorf("%w: the hub does not know this request", ErrHubOperationFailed)

// HubServer uses a private local socket, not the spider's public subscription
// broadcast. Possession of this same-user socket authorizes account operations.
type HubServer struct {
	HubCore   `json:"-"`
	routes    map[string]hubEndpoint
	server    *http.Server
	listener  *net.UnixListener
	Path      string `json:"-"`
	identity  os.FileInfo
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func ListenHubUnix(path string, hub *Hub) (*HubServer, error) {
	if hub == nil || !filepath.IsAbs(path) {
		return nil, errors.New("execution: hub requires an absolute private socket path")
	}
	parent, err := os.Stat(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	if !parent.IsDir() || parent.Mode().Perm()&0022 != 0 {
		return nil, errors.New("execution: hub socket directory must not be group/world writable")
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err // Never remove an existing socket to take ownership.
	}
	listener.SetUnlinkOnClose(false)
	identity, err := os.Lstat(path)
	if err == nil {
		err = os.Chmod(path, 0600)
	}
	if err != nil {
		_ = listener.Close()
		if current, statErr := os.Lstat(path); statErr == nil && identity != nil && os.SameFile(identity, current) {
			_ = os.Remove(path)
		}
		return nil, err
	}
	result := &HubServer{HubCore: HubCore{hub: hub}, routes: HubRouteTable(), listener: listener, Path: path, identity: identity, done: make(chan struct{})}
	result.server = &http.Server{Handler: http.HandlerFunc(result.serveHTTP), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second}
	goroutine.Detached("hub.ListenHubUnix", func() {
		defer close(result.done)
		_ = result.server.Serve(listener)
	})
	return result, nil
}

func (s *HubServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	endpoint, ok := s.routes[strings.TrimPrefix(r.URL.Path, "/v1/")]
	if !ok || !strings.HasPrefix(r.URL.Path, "/v1/") {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	endpoint.serveHTTP(&s.HubCore, w, r)
}

// hubEndpoint is a route as the socket server sees it.
type hubEndpoint struct {
	name      string
	serveHTTP func(c *HubCore, w http.ResponseWriter, r *http.Request)
}

// endpoint decodes the request strictly (4 MiB cap, no unknown fields, no trailing data), runs the command and
// writes the reply; a failure without a fixed code is the generic 409.
func (r hubRoute[Req, Resp]) endpoint() hubEndpoint {
	return hubEndpoint{name: r.name, serveHTTP: func(c *HubCore, w http.ResponseWriter, hr *http.Request) {
		hr.Body = http.MaxBytesReader(w, hr.Body, HubMaxRequestBytes)
		decoder := json.NewDecoder(hr.Body)
		decoder.DisallowUnknownFields()
		var req Req
		if err := decoder.Decode(&req); err != nil {
			http.Error(w, "invalid hub request", http.StatusBadRequest)
			return
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			http.Error(w, "invalid hub request", http.StatusBadRequest)
			return
		}
		reply, ok := r.Execute(hr.Context(), c, req)
		if !ok {
			http.Error(w, "hub operation failed; inspect account recovery state before retrying", http.StatusConflict)
			return
		}
		_ = json.NewEncoder(w).Encode(reply)
	}}
}

func (s *HubServer) Close() error {
	s.closeOnce.Do(func() {
		s.closeErr = s.server.Close()
		<-s.done
		s.closeErr = errors.Join(s.closeErr, s.hub.Close())
		if current, err := os.Lstat(s.Path); err == nil && os.SameFile(s.identity, current) {
			s.closeErr = errors.Join(s.closeErr, os.Remove(s.Path))
		}
	})
	return s.closeErr
}

type HubClient struct {
	Client    *http.Client    `json:"-"`
	Transport *http.Transport `json:"-"`
	// local, when set, answers calls in process (LocalHubPort) instead of over the socket.
	local *HubCore
	// noRiskLifts: the Hub of the current connection does not take PendingCommand.RiskLifts; a new connection
	// asks again. oldHubWarned limits the warning about it to one per client.
	noRiskLifts  atomic.Bool
	oldHubWarned atomic.Bool
}

// NewHubClient returns a client of the Hub socket. It owns one keep-alive transport: calls from any number of
// goroutines reuse its connections.
func NewHubClient(socketPath string) *HubClient {
	client := &HubClient{}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			client.noRiskLifts.Store(false)
			return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
		},
		MaxIdleConns: 16, MaxIdleConnsPerHost: 16, IdleConnTimeout: 25 * time.Second,
	}
	client.Client, client.Transport = &http.Client{Transport: transport, Timeout: hubClientTimeout}, transport
	return client
}

// Close only releases client connections. Accepted hub accounts remain active.
func (c *HubClient) Close() {
	if c.Transport != nil {
		c.Transport.CloseIdleConnections()
	}
}

func callHubSocket[Req, Resp any](ctx context.Context, c *HubClient, route hubRoute[Req, Resp], req Req) (Resp, error) {
	var zero Resp
	body, err := json.Marshal(req)
	if err != nil {
		return zero, err
	}
	if len(body) > HubMaxRequestBytes {
		return zero, errors.New("execution: hub request exceeds maximum size")
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://hub/v1/"+route.name, bytes.NewReader(body))
	if err != nil {
		return zero, err
	}
	r.Header.Set("Content-Type", "application/json")
	response, err := c.Client.Do(r)
	if err != nil {
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		return zero, ErrHubRequestFailed
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound || response.StatusCode == http.StatusBadRequest {
		if route.unsupported != nil {
			return zero, route.unsupported
		}
		return zero, errHubStatusUnknownRoute
	}
	if response.StatusCode != http.StatusOK {
		return zero, ErrHubOperationFailed
	}
	var reply HubReply[Resp]
	if err := json.NewDecoder(io.LimitReader(response.Body, 64<<20)).Decode(&reply); err != nil {
		return zero, err
	}
	return route.Decode(reply)
}

func (c *HubClient) LifecycleReader(account ledger.AccountKey) func(context.Context) *lifecycle.Snapshot {
	return func(ctx context.Context) *lifecycle.Snapshot {
		reply, err := CallHub(ctx, c, routeLifecycle, hubAccountReq{account})
		if err != nil {
			return nil
		}
		return reply.Snapshot
	}
}

// The typed command surface: each method is its route's call.

func (c *HubClient) Register(ctx context.Context, request HubAccountRegistration) error {
	_, err := CallHub(ctx, c, routeRegister, request)
	return err
}

func (c *HubClient) RegisterContributor(ctx context.Context, account ledger.AccountKey, request accountpkg.HubContributorRegistration) error {
	_, err := CallHub(ctx, c, routeRegisterContributor, HubAccountCmd[accountpkg.HubContributorRegistration]{account, request})
	return err
}

func (c *HubClient) Snapshot(ctx context.Context, account ledger.AccountKey) (ledger.AccountSnapshot, error) {
	return CallHub(ctx, c, routeSnapshot, hubAccountReq{account})
}

func (c *HubClient) RebalanceStrategy(ctx context.Context, account ledger.AccountKey, request accountpkg.StrategyRebalance, nowMS int64) error {
	_, err := CallHub(ctx, c, RouteRebalance, hubRebalanceReq{account, request, nowMS})
	return err
}

// ResumeStrategyTarget returns the zero recovery with an error when the accepted target's send failed.
func (c *HubClient) ResumeStrategyTarget(ctx context.Context, account ledger.AccountKey, request HubTargetResume) (HubTargetRecovery, error) {
	recovery, err := CallHub(ctx, c, routeTargetResume, HubAccountCmd[HubTargetResume]{account, request})
	if errors.Is(err, ErrHubSendFailed) {
		err = errors.New("execution: accepted hub target send requires account recovery")
	}
	if err != nil {
		return HubTargetRecovery{}, err
	}
	return recovery, nil
}

func (c *HubClient) ProjectionEvents(ctx context.Context, account ledger.AccountKey, name string, limit int) ([]store.CommittedEvent, error) {
	return CallHub(ctx, c, routeEvents, hubEventsReq{account, name, limit})
}

func (c *HubClient) AdvanceProjection(ctx context.Context, account ledger.AccountKey, name string, through int64) error {
	_, err := CallHub(ctx, c, routeAdvance, hubAdvanceReq{account, name, through})
	return err
}

func (c *HubClient) ObservePendingFeed(ctx context.Context, account ledger.AccountKey, observation accountpkg.PendingFeedObservation) (bool, error) {
	return CallHub(ctx, c, routeFeed, HubAccountCmd[accountpkg.PendingFeedObservation]{account, observation})
}

func (c *HubClient) ApplyPendingCommand(ctx context.Context, account ledger.AccountKey, command accountpkg.PendingCommand) (int64, error) {
	if c.noRiskLifts.Load() {
		command.RiskLifts = nil
	}
	revision, err := CallHub(ctx, c, RoutePendingCommand, HubAccountCmd[accountpkg.PendingCommand]{account, command})
	if command.RiskLifts == nil || command.Action != accountpkg.PendingCreate || !errors.Is(err, errHubStatusUnknownRoute) {
		return revision, err
	}
	// A Hub older than the field refuses the whole request, and the robot sends its commands in order: resend
	// without the count, or this create holds up every command behind it, exits included.
	command.RiskLifts = nil
	revision, err = CallHub(ctx, c, RoutePendingCommand, HubAccountCmd[accountpkg.PendingCommand]{account, command})
	if errors.Is(err, errHubStatusUnknownRoute) || errors.Is(err, ErrHubRequestFailed) {
		return revision, err // not shown to be the field
	}
	c.noRiskLifts.Store(true)
	if c.oldHubWarned.CompareAndSwap(false, true) {
		log.Warn("execution: the hub does not take the freeze counter; entries submitted during a freeze can be sent after the unfreeze, upgrade the hub",
			zap.String("account", account.Account), zap.String("venue", account.VenueSessionIdentity))
	}
	return revision, err
}

func (c *HubClient) PendingOrders(ctx context.Context, account ledger.AccountKey) ([]ledger.PendingDefinition, error) {
	return CallHub(ctx, c, routePendingOrders, hubAccountReq{account})
}

func (c *HubClient) ApplyTimeSeriesExit(ctx context.Context, account ledger.AccountKey, command accountpkg.TimeSeriesExitCommand) ([]accountpkg.TimeSeriesExitResult, error) {
	return CallHub(ctx, c, RouteTSExit, HubAccountCmd[accountpkg.TimeSeriesExitCommand]{account, command})
}

func (c *HubClient) BindTimeSeriesTakeover(ctx context.Context, account ledger.AccountKey, binding accountpkg.TimeSeriesTakeoverBinding) error {
	_, err := CallHub(ctx, c, routeTSTakeoverBind, HubAccountCmd[accountpkg.TimeSeriesTakeoverBinding]{account, binding})
	return err
}

func (c *HubClient) TimeSeriesProjection(ctx context.Context, account ledger.AccountKey, request accountpkg.TimeSeriesProjectionRequest) (accountpkg.TimeSeriesProjectionPage, error) {
	return CallHub(ctx, c, routeTSProjection, HubAccountCmd[accountpkg.TimeSeriesProjectionRequest]{account, request})
}

func (c *HubClient) ClaimStrategyWriter(ctx context.Context, account ledger.AccountKey, request accountpkg.StrategyWriterClaim) (accountpkg.StrategyWriterLease, error) {
	return CallHub(ctx, c, routeClaimWriter, HubAccountCmd[accountpkg.StrategyWriterClaim]{account, request})
}

func (c *HubClient) WriterLease(ctx context.Context, account ledger.AccountKey, strategy ledger.StrategyID) (HubWriterLease, error) {
	return CallHub(ctx, c, routeWriterLease, hubStrategyReq{account, strategy})
}

func (c *HubClient) RecoveryStatuses(ctx context.Context) ([]HubRecoveryStatus, error) {
	return CallHub(ctx, c, routeRecoveryStatus, HubNone{})
}

func (c *HubClient) DashboardStatus(ctx context.Context, account ledger.AccountKey, checkpoint int64) (accountpkg.DashboardAccountStatus, error) {
	return CallHub(ctx, c, routeDashboardStatus, hubThroughReq{account, checkpoint})
}

func (c *HubClient) DashboardTargets(ctx context.Context, account ledger.AccountKey) (*DashboardTargetPlan, error) {
	return CallHub(ctx, c, routeDashboardTargets, hubAccountReq{account})
}

func (c *HubClient) SetLossStopPolicy(ctx context.Context, account ledger.AccountKey, policy store.LossStopPolicy) error {
	_, err := CallHub(ctx, c, routeSetLossStop, HubAccountCmd[store.LossStopPolicy]{account, policy})
	return err
}

func (c *HubClient) LossStopStatus(ctx context.Context, account ledger.AccountKey) (store.LossStopStatus, error) {
	return CallHub(ctx, c, routeLossStop, hubAccountReq{account})
}

// OrderHaltStatus reads the order-rate halt of the Hub account.
func (c *HubClient) OrderHaltStatus(ctx context.Context, account ledger.AccountKey) (store.OrderHalt, error) {
	return CallHub(ctx, c, routeOrderHalt, hubAccountReq{account})
}

// UnfreezeRisk re-verifies the Hub account and lifts its risk freeze; by names the operator.
func (c *HubClient) UnfreezeRisk(ctx context.Context, account ledger.AccountKey, by string) error {
	reply, err := CallHub(ctx, c, routeUnfreezeRisk, hubResetHaltReq{account, by})
	if err == nil && reply.Refused != "" {
		err = errors.New(reply.Refused)
	}
	return err
}

// AlignExchange previews or applies the alignment of the Hub account's ledger with the exchange.
func (c *HubClient) AlignExchange(ctx context.Context, key ledger.AccountKey, apply bool, digest, by string) (accountpkg.Alignment, error) {
	reply, err := CallHub(ctx, c, routeAlignExchange, hubAlignReq{key, apply, digest, by})
	if err == nil && reply.Refused != "" {
		err = errors.New(reply.Refused)
	}
	return reply.Alignment, err
}

// ReadExchangeData reads what the exchange holds about the Hub account through the Hub's venue session.
func (c *HubClient) ReadExchangeData(ctx context.Context, key ledger.AccountKey, request core.ExchangeDataRequest) (json.RawMessage, error) {
	reply, err := CallHub(ctx, c, routeExchangeData, hubExchangeDataReq{key, request})
	if err == nil && reply.Refused != "" {
		err = errors.New(reply.Refused)
	}
	return reply.Data, err
}

// ResetOrderHalt clears the order-rate halt of the Hub account; by names the operator.
func (c *HubClient) ResetOrderHalt(ctx context.Context, account ledger.AccountKey, by string) error {
	_, err := CallHub(ctx, c, routeResetOrderHalt, hubResetHaltReq{account, by})
	return err
}

// EntryGateStatus reads the merged entry gate of the Hub account.
func (c *HubClient) EntryGateStatus(ctx context.Context, account ledger.AccountKey) (store.EntryGateStatus, error) {
	return CallHub(ctx, c, routeEntryGate, hubAccountReq{account})
}

// SetEntryGate closes or opens the operator entry gate of the Hub account; by names the operator.
func (c *HubClient) SetEntryGate(ctx context.Context, account ledger.AccountKey, closed bool, by, note string) (store.EntryGateStatus, error) {
	return CallHub(ctx, c, routeSetEntryGate, hubSetGateReq{account, closed, by, note})
}

// ReopenRejectedOrder is the audited operator command that moves a rejected order that later received a fill
// back to Unknown for recovery (order_reopen.go). It reports false for a replay of a recorded command.
func (c *HubClient) ReopenRejectedOrder(ctx context.Context, account ledger.AccountKey, cmd store.OrderReopen) (bool, error) {
	return CallHub(ctx, c, routeOrderReopen, HubAccountCmd[store.OrderReopen]{account, cmd})
}

func (c *HubClient) SetAdmissionPolicy(ctx context.Context, account ledger.AccountKey, registrant string, policy store.AdmissionPolicy) error {
	_, err := CallHub(ctx, c, routeSetAdmission, hubAdmissionReq{account, registrant, policy})
	return err
}

func (c *HubClient) AdmissionStatus(ctx context.Context, account ledger.AccountKey) (store.AdmissionStatus, error) {
	return CallHub(ctx, c, routeAdmission, hubAccountReq{account})
}

func (c *HubClient) AccountRisk(ctx context.Context, account ledger.AccountKey) (ledger.PortfolioRisk, error) {
	return CallHub(ctx, c, routeAccountRisk, hubAccountReq{account})
}

func (c *HubClient) StrategyTotals(ctx context.Context, account ledger.AccountKey, strategy ledger.StrategyID) (store.StrategyTotals, error) {
	return CallHub(ctx, c, routeStrategyTotals, hubStrategyReq{account, strategy})
}

func (c *HubClient) VisibleQuote(ctx context.Context, account ledger.AccountKey, instrument string) (ledger.VisibleQuote, error) {
	return CallHub(ctx, c, routeVisibleQuote, hubInstrumentReq{account, instrument})
}

func (c *HubClient) DefaultLimitPrice(ctx context.Context, account ledger.AccountKey, instrument string, side ledger.OrderSide, seconds int) (float64, error) {
	return CallHub(ctx, c, routeDefaultLimitPrice, hubLimitPriceReq{account, instrument, side, seconds})
}

func (c *HubClient) InstrumentSettled(ctx context.Context, account ledger.AccountKey, instrument ledger.Instrument, option bool) (bool, error) {
	return CallHub(ctx, c, routeInstrumentSettled, hubSettledReq{account, instrument, option})
}

// policyReceipt gives a committed-but-unsent policy back as its receipt's SendError, never as a call failure.
func policyReceipt(receipt accountpkg.PolicyReceipt, err error) (accountpkg.PolicyReceipt, error) {
	if errors.Is(err, ErrHubSendFailed) {
		receipt.SendError = errors.New("execution: accepted policy send requires account recovery; do not create another acceptance identity")
		return receipt, nil
	}
	return receipt, err
}

func (c *HubClient) AcceptPolicyBatch(ctx context.Context, account ledger.AccountKey, request accountpkg.PolicyAcceptance) (accountpkg.PolicyReceipt, error) {
	return policyReceipt(CallHub(ctx, c, routePolicyAccept, HubAccountCmd[accountpkg.PolicyAcceptance]{account, request}))
}

func (c *HubClient) CancelPolicyEntries(ctx context.Context, account ledger.AccountKey, request store.HubPolicyEntriesCancel) error {
	_, err := CallHub(ctx, c, routePolicyCancelEntries, HubAccountCmd[store.HubPolicyEntriesCancel]{account, request})
	return err
}

func (c *HubClient) PolicyEvidence(ctx context.Context, account ledger.AccountKey, strategy ledger.StrategyID) (accountpkg.PolicyEvidence, error) {
	return CallHub(ctx, c, routePolicyEvidence, hubStrategyReq{account, strategy})
}

func (c *HubClient) ResumePolicy(ctx context.Context, account ledger.AccountKey, request HubPolicyResume) (accountpkg.PolicyReceipt, bool, error) {
	reply, err := CallHub(ctx, c, routePolicyResume, HubAccountCmd[HubPolicyResume]{account, request})
	receipt, err := policyReceipt(reply.Receipt, err)
	return receipt, reply.Found, err
}

// ApplySettleEvent delivers one ledger event to the Hub account. The event identity is the idempotency key: a
// repeat from any sender is answered with Applied false.
func (c *HubClient) ApplySettleEvent(ctx context.Context, account ledger.AccountKey, sender string, event ledger.BookEvent) (accountpkg.SettleOutcome, error) {
	return CallHub(ctx, c, RouteSettleEvent, HubAccountCmd[SettleEnvelope]{account, SettleEnvelope{Version: accountpkg.SettleProtocolVersion, Sender: sender, Event: event}})
}

// SettleState reads the ledger's persisted settlement schedule.
func (c *HubClient) SettleState(ctx context.Context, account ledger.AccountKey) (store.SettleState, error) {
	reply, err := CallHub(ctx, c, RouteSettleState, HubSettleStateReq{account, accountpkg.SettleProtocolVersion})
	return reply.State, err
}

// SetMarketState gives the account's paper venue the market state of an instrument (a real venue ignores it).
func (c *HubClient) SetMarketState(ctx context.Context, account ledger.AccountKey, instrument string, state ledger.MarketState) error {
	_, err := CallHub(ctx, c, routeSettleMarket, HubAccountCmd[MarketStateEnvelope]{account, MarketStateEnvelope{Version: accountpkg.SettleProtocolVersion, Instrument: instrument, State: state}})
	return err
}

// SettleStatus reads the Hub's settle-event delivery record of the account.
func (c *HubClient) SettleStatus(ctx context.Context, account ledger.AccountKey) (accountpkg.SettleStatus, error) {
	return CallHub(ctx, c, routeSettleStatus, hubAccountReq{account})
}
