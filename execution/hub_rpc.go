package execution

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
	"time"

	"github.com/banbox/banbot/internal/lifecycle"
)

const hubMaxRequestBytes = 4 << 20

const hubClientTimeout = 30 * time.Second

// ErrHubRequestFailed / ErrHubOperationFailed are the generic, credential-free
// failures a robot sees when the hub is unreachable or its owner operation
// failed (typically a transient exchange/network problem). Callers may retry.
var (
	ErrHubRequestFailed   = errors.New("execution: hub request failed; outcome may require recovery")
	ErrHubOperationFailed = errors.New("execution: hub operation failed; inspect account recovery state before retrying")
)

// errHubStatusUnknownRoute is a 404 or 400 reply: the Hub does not know the path or the request shape. For
// every other message it is the generic operation failure (ErrHubOperationFailed); a route's `unsupported` types it.
var errHubStatusUnknownRoute = fmt.Errorf("%w: the hub does not know this request", ErrHubOperationFailed)

// HubServer uses a private local socket, not the spider's public subscription
// broadcast. Possession of this same-user socket authorizes account operations.
type HubServer struct {
	hubCore
	routes    map[string]hubEndpoint
	server    *http.Server
	listener  *net.UnixListener
	path      string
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
	result := &HubServer{hubCore: hubCore{hub: hub}, routes: hubRouteTable(), listener: listener, path: path, identity: identity, done: make(chan struct{})}
	result.server = &http.Server{Handler: http.HandlerFunc(result.serveHTTP), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second}
	go func() {
		defer close(result.done)
		_ = result.server.Serve(listener)
	}()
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
	endpoint.serveHTTP(&s.hubCore, w, r)
}

// hubEndpoint is a route as the socket server sees it.
type hubEndpoint struct {
	name      string
	serveHTTP func(c *hubCore, w http.ResponseWriter, r *http.Request)
}

// endpoint decodes the request strictly (4 MiB cap, no unknown fields, no trailing data), runs the command and
// writes the reply; a failure without a fixed code is the generic 409.
func (r hubRoute[Req, Resp]) endpoint() hubEndpoint {
	return hubEndpoint{name: r.name, serveHTTP: func(c *hubCore, w http.ResponseWriter, hr *http.Request) {
		hr.Body = http.MaxBytesReader(w, hr.Body, hubMaxRequestBytes)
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
		reply, ok := r.execute(hr.Context(), c, req)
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
		if current, err := os.Lstat(s.path); err == nil && os.SameFile(s.identity, current) {
			s.closeErr = errors.Join(s.closeErr, os.Remove(s.path))
		}
	})
	return s.closeErr
}

type HubClient struct {
	client    *http.Client
	transport *http.Transport
	// local, when set, answers calls in process (LocalHubPort) instead of over the socket.
	local *hubCore
}

// NewHubClient returns a client of the Hub socket. It owns one keep-alive transport: calls from any number of
// goroutines reuse its connections.
func NewHubClient(socketPath string) *HubClient {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
		},
		MaxIdleConns: 16, MaxIdleConnsPerHost: 16, IdleConnTimeout: 25 * time.Second,
	}
	return &HubClient{client: &http.Client{Transport: transport, Timeout: hubClientTimeout}, transport: transport}
}

// Close only releases client connections. Accepted hub accounts remain active.
func (c *HubClient) Close() {
	if c.transport != nil {
		c.transport.CloseIdleConnections()
	}
}

func callHubSocket[Req, Resp any](ctx context.Context, c *HubClient, route hubRoute[Req, Resp], req Req) (Resp, error) {
	var zero Resp
	body, err := json.Marshal(req)
	if err != nil {
		return zero, err
	}
	if len(body) > hubMaxRequestBytes {
		return zero, errors.New("execution: hub request exceeds maximum size")
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://hub/v1/"+route.name, bytes.NewReader(body))
	if err != nil {
		return zero, err
	}
	r.Header.Set("Content-Type", "application/json")
	response, err := c.client.Do(r)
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
	var reply hubReply[Resp]
	if err := json.NewDecoder(io.LimitReader(response.Body, 64<<20)).Decode(&reply); err != nil {
		return zero, err
	}
	return route.decode(reply)
}

func (c *HubClient) LifecycleReader(account AccountKey) func(context.Context) *lifecycle.Snapshot {
	return func(ctx context.Context) *lifecycle.Snapshot {
		reply, err := callHub(ctx, c, routeLifecycle, hubAccountReq{account})
		if err != nil {
			return nil
		}
		return reply.Snapshot
	}
}

// The typed command surface: each method is its route's call.

func (c *HubClient) Register(ctx context.Context, request HubAccountRegistration) error {
	_, err := callHub(ctx, c, routeRegister, request)
	return err
}

func (c *HubClient) RegisterContributor(ctx context.Context, account AccountKey, request HubContributorRegistration) error {
	_, err := callHub(ctx, c, routeRegisterContributor, hubAccountCmd[HubContributorRegistration]{account, request})
	return err
}

func (c *HubClient) Snapshot(ctx context.Context, account AccountKey) (AccountSnapshot, error) {
	return callHub(ctx, c, routeSnapshot, hubAccountReq{account})
}

func (c *HubClient) RebalanceStrategy(ctx context.Context, account AccountKey, request StrategyRebalance, nowMS int64) error {
	_, err := callHub(ctx, c, routeRebalance, hubRebalanceReq{account, request, nowMS})
	return err
}

// ResumeStrategyTarget returns the zero recovery with an error when the accepted target's send failed.
func (c *HubClient) ResumeStrategyTarget(ctx context.Context, account AccountKey, request HubTargetResume) (HubTargetRecovery, error) {
	recovery, err := callHub(ctx, c, routeTargetResume, hubAccountCmd[HubTargetResume]{account, request})
	if errors.Is(err, errHubSendFailed) {
		err = errors.New("execution: accepted hub target send requires account recovery")
	}
	if err != nil {
		return HubTargetRecovery{}, err
	}
	return recovery, nil
}

func (c *HubClient) ProjectionEvents(ctx context.Context, account AccountKey, name string, limit int) ([]CommittedEvent, error) {
	return callHub(ctx, c, routeEvents, hubEventsReq{account, name, limit})
}

func (c *HubClient) AdvanceProjection(ctx context.Context, account AccountKey, name string, through int64) error {
	_, err := callHub(ctx, c, routeAdvance, hubAdvanceReq{account, name, through})
	return err
}

func (c *HubClient) ObservePendingFeed(ctx context.Context, account AccountKey, observation PendingFeedObservation) (bool, error) {
	return callHub(ctx, c, routeFeed, hubAccountCmd[PendingFeedObservation]{account, observation})
}

func (c *HubClient) ApplyPendingCommand(ctx context.Context, account AccountKey, command PendingCommand) (int64, error) {
	return callHub(ctx, c, routePendingCommand, hubAccountCmd[PendingCommand]{account, command})
}

func (c *HubClient) PendingOrders(ctx context.Context, account AccountKey) ([]PendingDefinition, error) {
	return callHub(ctx, c, routePendingOrders, hubAccountReq{account})
}

func (c *HubClient) ApplyTimeSeriesExit(ctx context.Context, account AccountKey, command TimeSeriesExitCommand) ([]TimeSeriesExitResult, error) {
	return callHub(ctx, c, routeTSExit, hubAccountCmd[TimeSeriesExitCommand]{account, command})
}

func (c *HubClient) BindTimeSeriesTakeover(ctx context.Context, account AccountKey, binding TimeSeriesTakeoverBinding) error {
	_, err := callHub(ctx, c, routeTSTakeoverBind, hubAccountCmd[TimeSeriesTakeoverBinding]{account, binding})
	return err
}

func (c *HubClient) TimeSeriesProjection(ctx context.Context, account AccountKey, request TimeSeriesProjectionRequest) (TimeSeriesProjectionPage, error) {
	return callHub(ctx, c, routeTSProjection, hubAccountCmd[TimeSeriesProjectionRequest]{account, request})
}

func (c *HubClient) ClaimStrategyWriter(ctx context.Context, account AccountKey, request StrategyWriterClaim) (StrategyWriterLease, error) {
	return callHub(ctx, c, routeClaimWriter, hubAccountCmd[StrategyWriterClaim]{account, request})
}

func (c *HubClient) WriterLease(ctx context.Context, account AccountKey, strategy StrategyID) (HubWriterLease, error) {
	return callHub(ctx, c, routeWriterLease, hubStrategyReq{account, strategy})
}

func (c *HubClient) RecoveryStatuses(ctx context.Context) ([]HubRecoveryStatus, error) {
	return callHub(ctx, c, routeRecoveryStatus, hubNone{})
}

func (c *HubClient) DashboardStatus(ctx context.Context, account AccountKey, checkpoint int64) (DashboardAccountStatus, error) {
	return callHub(ctx, c, routeDashboardStatus, hubThroughReq{account, checkpoint})
}

func (c *HubClient) DashboardTargets(ctx context.Context, account AccountKey) (*DashboardTargetPlan, error) {
	return callHub(ctx, c, routeDashboardTargets, hubAccountReq{account})
}

func (c *HubClient) SetLossStopPolicy(ctx context.Context, account AccountKey, policy LossStopPolicy) error {
	_, err := callHub(ctx, c, routeSetLossStop, hubAccountCmd[LossStopPolicy]{account, policy})
	return err
}

func (c *HubClient) LossStopStatus(ctx context.Context, account AccountKey) (LossStopStatus, error) {
	return callHub(ctx, c, routeLossStop, hubAccountReq{account})
}

// OrderHaltStatus reads the order-rate halt of the Hub account.
func (c *HubClient) OrderHaltStatus(ctx context.Context, account AccountKey) (OrderHalt, error) {
	return callHub(ctx, c, routeOrderHalt, hubAccountReq{account})
}

// ResetOrderHalt clears the order-rate halt of the Hub account; by names the operator.
func (c *HubClient) ResetOrderHalt(ctx context.Context, account AccountKey, by string) error {
	_, err := callHub(ctx, c, routeResetOrderHalt, hubResetHaltReq{account, by})
	return err
}

// ReopenRejectedOrder is the audited operator command that moves a rejected order that later received a fill
// back to Unknown for recovery (order_reopen.go). It reports false for a replay of a recorded command.
func (c *HubClient) ReopenRejectedOrder(ctx context.Context, account AccountKey, cmd OrderReopen) (bool, error) {
	return callHub(ctx, c, routeOrderReopen, hubAccountCmd[OrderReopen]{account, cmd})
}

func (c *HubClient) SetAdmissionPolicy(ctx context.Context, account AccountKey, registrant string, policy AdmissionPolicy) error {
	_, err := callHub(ctx, c, routeSetAdmission, hubAdmissionReq{account, registrant, policy})
	return err
}

func (c *HubClient) AdmissionStatus(ctx context.Context, account AccountKey) (AdmissionStatus, error) {
	return callHub(ctx, c, routeAdmission, hubAccountReq{account})
}

func (c *HubClient) AccountRisk(ctx context.Context, account AccountKey) (PortfolioRisk, error) {
	return callHub(ctx, c, routeAccountRisk, hubAccountReq{account})
}

func (c *HubClient) StrategyTotals(ctx context.Context, account AccountKey, strategy StrategyID) (StrategyTotals, error) {
	return callHub(ctx, c, routeStrategyTotals, hubStrategyReq{account, strategy})
}

func (c *HubClient) VisibleQuote(ctx context.Context, account AccountKey, instrument string) (VisibleQuote, error) {
	return callHub(ctx, c, routeVisibleQuote, hubInstrumentReq{account, instrument})
}

func (c *HubClient) DefaultLimitPrice(ctx context.Context, account AccountKey, instrument string, side OrderSide, seconds int) (float64, error) {
	return callHub(ctx, c, routeDefaultLimitPrice, hubLimitPriceReq{account, instrument, side, seconds})
}

func (c *HubClient) InstrumentSettled(ctx context.Context, account AccountKey, instrument Instrument, option bool) (bool, error) {
	return callHub(ctx, c, routeInstrumentSettled, hubSettledReq{account, instrument, option})
}

// policyReceipt gives a committed-but-unsent policy back as its receipt's SendError, never as a call failure.
func policyReceipt(receipt PolicyReceipt, err error) (PolicyReceipt, error) {
	if errors.Is(err, errHubSendFailed) {
		receipt.SendError = errors.New("execution: accepted policy send requires account recovery; do not create another acceptance identity")
		return receipt, nil
	}
	return receipt, err
}

func (c *HubClient) AcceptPolicyBatch(ctx context.Context, account AccountKey, request PolicyAcceptance) (PolicyReceipt, error) {
	return policyReceipt(callHub(ctx, c, routePolicyAccept, hubAccountCmd[PolicyAcceptance]{account, request}))
}

func (c *HubClient) CancelPolicyEntries(ctx context.Context, account AccountKey, request HubPolicyEntriesCancel) error {
	_, err := callHub(ctx, c, routePolicyCancelEntries, hubAccountCmd[HubPolicyEntriesCancel]{account, request})
	return err
}

func (c *HubClient) PolicyEvidence(ctx context.Context, account AccountKey, strategy StrategyID) (PolicyEvidence, error) {
	return callHub(ctx, c, routePolicyEvidence, hubStrategyReq{account, strategy})
}

func (c *HubClient) ResumePolicy(ctx context.Context, account AccountKey, request HubPolicyResume) (PolicyReceipt, bool, error) {
	reply, err := callHub(ctx, c, routePolicyResume, hubAccountCmd[HubPolicyResume]{account, request})
	receipt, err := policyReceipt(reply.Receipt, err)
	return receipt, reply.Found, err
}

// ApplySettleEvent delivers one ledger event to the Hub account. The event identity is the idempotency key: a
// repeat from any sender is answered with Applied false.
func (c *HubClient) ApplySettleEvent(ctx context.Context, account AccountKey, sender string, event BookEvent) (SettleOutcome, error) {
	return callHub(ctx, c, routeSettleEvent, hubAccountCmd[SettleEnvelope]{account, SettleEnvelope{Version: SettleProtocolVersion, Sender: sender, Event: event}})
}

// SettleState reads the ledger's persisted settlement schedule.
func (c *HubClient) SettleState(ctx context.Context, account AccountKey) (SettleState, error) {
	reply, err := callHub(ctx, c, routeSettleState, hubSettleStateReq{account, SettleProtocolVersion})
	return reply.State, err
}

// SettleStatus reads the Hub's settle-event delivery record of the account.
func (c *HubClient) SettleStatus(ctx context.Context, account AccountKey) (SettleStatus, error) {
	return callHub(ctx, c, routeSettleStatus, hubAccountReq{account})
}
