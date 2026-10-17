// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package substrate

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/google/uuid"
	"github.com/ktock/checkpointd/internal/ate"
	"github.com/ktock/checkpointd/internal/harness"
	"github.com/ktock/checkpointd/proto"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	protolib "google.golang.org/protobuf/proto"
)

// Compile-time interface assertions.
var _ harness.Harness = (*SubstrateHarness)(nil)
var _ harness.Execution = (*substrateExecution)(nil)

// healthCheckTimeout defines the maximum time Start waits for a freshly
// created/resumed actor's harness to become reachable and ready.
const healthCheckTimeout = 10 * time.Second

// workerKeepaliveParams is applied to every gRPC connection to a worker's
// HarnessService. Without it, a Run call's stream.Recv() loop has no read
// deadline of its own and can block indefinitely if the worker pod is
// killed while a call is in flight.
var workerKeepaliveParams = keepalive.ClientParameters{
	Time:                20 * time.Second,
	Timeout:             10 * time.Second,
	PermitWithoutStream: true,
}

// DefaultSuspendActorTimeout is the client-side SuspendActor timeout, kept one minute above Substrate's 10-minute maxRPCDeadline in cmd/ateapi/main.go.
const DefaultSuspendActorTimeout = 11 * time.Minute

// SubstrateHarness manages execution in a SubstrATE sandboxed actor over gRPC HarnessService.
type SubstrateHarness struct {
	harnessID string
	namespace string // the actor's atespace, used to route to it
	ateClient *ate.Client
	port      int
	dialOpts  []grpc.DialOption
	// suspendActorTimeout is the client-side timeout Checkpoint applies to
	// SuspendActor.
	suspendActorTimeout time.Duration
	// healthCheckTimeout overrides the package default when non-zero. Only
	// tests set it, to shrink the wait for a permanently unreachable worker.
	healthCheckTimeout time.Duration
	routerAddr         string
	routerCertFile     string
	routerCAFile       string
	// egressPolicy, when set, is given to every actor before it resumes, since Substrate denies all egress to an actor without one.
	egressPolicy func() *ateapipb.EgressPolicy
	// templateUse, when set, records the ActorTemplate of every actor before it starts and refuses one kagent may delete.
	templateUse TemplateUse
	// incarnations issues and resolves the tokens checkIncarnation stamps processes with.
	incarnations Incarnations
}

// TemplateUse records which ActorTemplate each actor runs on, and refuses one kagent was told it may delete.
type TemplateUse interface {
	// Use records that actorID runs on template, and then refuses template when it was released, which runs before the actor is created or resumed.
	Use(ctx context.Context, actorID string, template *ateapipb.ObjectRef) error
	// Forget removes actorID's record once its actor is deleted.
	Forget(ctx context.Context, actorID string) error
}

// SetTemplateUse makes every start of an actor first record its ActorTemplate with u, and every deletion forget it.
func (h *SubstrateHarness) SetTemplateUse(u TemplateUse) {
	h.templateUse = u
}

// SetEgressPolicy makes every actor of this harness get policy before it resumes.
func (h *SubstrateHarness) SetEgressPolicy(policy *ateapipb.EgressPolicy) {
	h.SetEgressPolicySource(func() *ateapipb.EgressPolicy { return policy })
}

// SetEgressPolicySource makes every actor of this harness get the policy source returns when it is applied, which may change over time.
func (h *SubstrateHarness) SetEgressPolicySource(source func() *ateapipb.EgressPolicy) {
	h.egressPolicy = source
}

// EgressPolicy returns the policy every actor of this harness gets now, or nil if it has none.
func (h *SubstrateHarness) EgressPolicy() *ateapipb.EgressPolicy {
	if h.egressPolicy == nil {
		return nil
	}
	return h.egressPolicy()
}

// ApplyEgressPolicy gives actorID's actor the harness's current egress policy, which a running actor applies without a restart.
func (h *SubstrateHarness) ApplyEgressPolicy(ctx context.Context, actorID string) error {
	return h.ensureEgressPolicy(ctx, actorID)
}

func (h *SubstrateHarness) resolvedHealthCheckTimeout() time.Duration {
	if h.healthCheckTimeout <= 0 {
		return healthCheckTimeout
	}
	return h.healthCheckTimeout
}

// ControlAPIOptions configures how New's control-API client authenticates to,
// and verifies the identity of, Agent Substrate's control API.
type ControlAPIOptions struct {
	// CAFile is a PEM file containing the control API's own trust bundle.
	// Empty disables server certificate verification.
	CAFile string
	// TokenFile is a bearer token file for the control API.
	TokenFile string
	// RouterAddr is atenet-router's mTLS CONNECT-ingress address, used to reach
	// actor worker ports when RouterCertFile is set. Empty falls back to
	// defaultActorRouterAddr.
	RouterAddr string
	// RouterCertFile is a PEM credential bundle, a pod certificate and its key, that atenet-router admits.
	// Start CONNECT-tunnels through atenet-router when it is set, or dials a worker pod IP directly when not.
	RouterCertFile string
	// RouterCAFile is a PEM file with the trust bundle atenet-router's serving certificate chains to.
	RouterCAFile string
	// Incarnations issues the tokens every start checks a resumed process by, which every harness needs.
	Incarnations Incarnations
}

// NewForTemplate creates agent id's harness, which runs actors from tmpl with egress policy, if any.
func NewForTemplate(id string, tmpl *ateapipb.ActorTemplate, port int, policy *ateapipb.EgressPolicy, endpoint string, ctrlOpts ControlAPIOptions) (*SubstrateHarness, error) {
	h, err := New(id, endpoint, tmpl.GetMetadata().GetAtespace(), tmpl.GetMetadata().GetName(), port, 0, ctrlOpts)
	if err != nil {
		return nil, fmt.Errorf("building harness: %w", err)
	}
	h.SetEgressPolicy(policy)
	return h, nil
}

// New creates a new SubstrateHarness.
func New(harnessID string, endpoint string, namespace string, template string, port int, suspendActorTimeout time.Duration, ctrlOpts ControlAPIOptions, opts ...grpc.DialOption) (*SubstrateHarness, error) {
	if port == 0 {
		port = 50053 // Default HarnessService port
	}
	if namespace == "" {
		namespace = "ax"
	}
	if template == "" {
		template = "ax-harness-antigravity-template"
	}
	if suspendActorTimeout <= 0 {
		suspendActorTimeout = DefaultSuspendActorTimeout
	}
	routerAddr := ctrlOpts.RouterAddr
	if routerAddr == "" {
		routerAddr = defaultActorRouterAddr
	}
	controlOpts, err := controlDialOptions(ctrlOpts)
	if err != nil {
		return nil, err
	}
	client, err := ate.NewClient(namespace, template, endpoint, controlOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create ATE client: %w", err)
	}
	if len(opts) == 0 {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	opts = append(opts, grpc.WithStatsHandler(otelgrpc.NewClientHandler()), grpc.WithKeepaliveParams(workerKeepaliveParams))
	return &SubstrateHarness{
		harnessID:           harnessID,
		namespace:           namespace,
		ateClient:           client,
		port:                port,
		dialOpts:            opts,
		suspendActorTimeout: suspendActorTimeout,
		routerAddr:          routerAddr,
		routerCertFile:      ctrlOpts.RouterCertFile,
		incarnations:        ctrlOpts.Incarnations,
		routerCAFile:        ctrlOpts.RouterCAFile,
	}, nil
}

// NewTemplateLister returns a client that lists ActorTemplates from the Control API at endpoint, authenticated the same way as New's harnesses.
func NewTemplateLister(endpoint string, ctrlOpts ControlAPIOptions) (*ate.TemplateLister, error) {
	controlOpts, err := controlDialOptions(ctrlOpts)
	if err != nil {
		return nil, err
	}
	return ate.NewTemplateLister(endpoint, controlOpts...)
}

// controlKeepaliveParams is applied to the control-API connection.
// api.ate-system.svc is a headless Service (no ClusterIP/kube-proxy VIP in
// front of it), so DNS hands back its backend pods' own IPs directly and
// gRPC's pick_first policy pins this connection to one of them for its
// whole lifetime. Without keepalive, that pinned backend going away (a
// restart, a reschedule) leaves the connection silently stale: nothing
// detects it until a real RPC tries to use it and stalls for several
// seconds while TCP/gRPC discovers the connection is dead and reconnects.
var controlKeepaliveParams = keepalive.ClientParameters{
	Time:                6 * time.Minute,
	Timeout:             10 * time.Second,
	PermitWithoutStream: true,
}

// controlDialOptions returns the dial options New uses to authenticate to
// the real Agent Substrate Control API.
func controlDialOptions(ctrlOpts ControlAPIOptions) ([]grpc.DialOption, error) {
	tlsConfig := &tls.Config{}
	if ctrlOpts.CAFile == "" {
		tlsConfig.InsecureSkipVerify = true
	} else {
		pem, err := os.ReadFile(ctrlOpts.CAFile)
		if err != nil {
			return nil, fmt.Errorf("reading substrate control API CA file %q: %w", ctrlOpts.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("substrate control API CA file %q contains no valid certificates", ctrlOpts.CAFile)
		}
		tlsConfig.RootCAs = pool
	}
	controlCreds := grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig))
	opts := append([]grpc.DialOption{controlCreds}, controlAPIBearerTokenOption(ctrlOpts.TokenFile)...)
	return append(opts, grpc.WithKeepaliveParams(controlKeepaliveParams)), nil
}

// tokenFileReadable reports whether path is non-empty and currently stat-able.
func tokenFileReadable(path string) bool {
	if path == "" {
		return false
	}
	_, err := os.Stat(path)
	return err == nil
}

// controlAPIBearerTokenOption returns a PerRPCCredentials dial option that
// attaches a bearer token read from tokenFile to every control API call, or
// nil if tokenFile is empty or unreadable.
func controlAPIBearerTokenOption(tokenFile string) []grpc.DialOption {
	if !tokenFileReadable(tokenFile) {
		return nil
	}
	return []grpc.DialOption{grpc.WithPerRPCCredentials(bearerTokenFileCreds(tokenFile))}
}

// bearerTokenFileCreds implements credentials.PerRPCCredentials, re-reading
// the token file on every call so a kubelet-refreshed projected token is
// picked up without restarting.
type bearerTokenFileCreds string

func (c bearerTokenFileCreds) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	b, err := os.ReadFile(string(c))
	if err != nil {
		return nil, fmt.Errorf("read substrate control API bearer token file %q: %w", c, err)
	}
	token := strings.TrimSpace(string(b))
	if token == "" {
		return nil, fmt.Errorf("substrate control API bearer token file %q is empty", c)
	}
	return map[string]string{"authorization": "Bearer " + token}, nil
}

func (c bearerTokenFileCreds) RequireTransportSecurity() bool { return true }

// defaultActorRouterAddr is atenet-router's in-cluster mTLS CONNECT listener,
// used when ControlAPIOptions.RouterAddr is empty. A
// WorkerPool's own NetworkPolicy restricts ingress on worker pods to
// app=atenet-router in ate-system only, so a plain client outside the
// substrate mesh cannot dial a worker pod IP directly (it gets a bare TCP
// timeout) and must CONNECT-tunnel through the router instead, the same
// path real actor traffic takes.
const defaultActorRouterAddr = "atenet-router.ate-system.svc:8444"

// routerServerName is the name atenet-router's serving certificate carries.
const routerServerName = "atenet-router.ate-system.svc"

// routerTLSConfig returns the TLS config atenet-router admits, reading certFile and caFile again on every call since the kubelet rotates them.
func routerTLSConfig(certFile, caFile string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, certFile)
	if err != nil {
		return nil, fmt.Errorf("loading atenet-router client certificate %s: %w", certFile, err)
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}, ServerName: routerServerName}
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("reading atenet-router CA file %s: %w", caFile, err)
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("atenet-router CA file %s contains no certificates", caFile)
		}
	}
	return cfg, nil
}

// targetActorHeader names the actor atenet-router routes a CONNECT request to, as "<atespace>/<actor>".
const targetActorHeader = "ate-target-actor"

// dialThroughRouter opens a plaintext connection to the given port of the actor named name in atespace by
// CONNECT-tunneling through atenet-router, since a worker pod is not reachable directly (see defaultActorRouterAddr).
func dialThroughRouter(ctx context.Context, routerAddr string, tlsConfig *tls.Config, atespace, name, port string) (net.Conn, error) {
	// The router routes on the target-actor header and takes only the port from the authority.
	authority := net.JoinHostPort(name+"."+atespace, port)
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", routerAddr)
	if err != nil {
		return nil, fmt.Errorf("dialing atenet-router at %s: %w", routerAddr, err)
	}
	// atenet-router admits a CONNECT only over TLS with a client certificate it trusts.
	if tlsConfig != nil {
		tlsConn := tls.Client(conn, tlsConfig)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			conn.Close()
			return nil, fmt.Errorf("TLS handshake with atenet-router at %s: %w", routerAddr, err)
		}
		conn = tlsConn
	}
	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Host: authority},
		Host:   authority,
		Header: http.Header{targetActorHeader: {atespace + "/" + name}},
	}
	if err := req.Write(conn); err != nil {
		conn.Close()
		return nil, fmt.Errorf("writing CONNECT request to atenet-router: %w", err)
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, req)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("reading CONNECT response from atenet-router: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		resp.Body.Close()
		conn.Close()
		msg := strings.TrimSpace(string(body))
		if msg == "" {
			msg = resp.Status
		}
		return nil, fmt.Errorf("atenet-router rejected CONNECT to %s: %s: %s", authority, resp.Status, msg)
	}
	// http.ReadResponse may buffer bytes past the header boundary into
	// reader; wrap conn so a caller's Read sees them instead of losing them.
	return &bufferedConn{Conn: conn, reader: reader}, nil
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

// DeleteActor deletes the Substrate actor backing conversationID.
func (h *SubstrateHarness) DeleteActor(ctx context.Context, conversationID string) error {
	if err := h.ateClient.DeleteActor(ctx, conversationID); err != nil {
		return err
	}
	return h.forgetTemplate(ctx, conversationID)
}

// resumeActor ensures conversationID's actor is running with an assigned
// worker, declaratively driven by whatever state GetActor reports.
func (h *SubstrateHarness) resumeActor(ctx context.Context, conversationID string) (actor *ateapipb.Actor, created bool, err error) {
	actor, err = h.resumeOrCreateActor(ctx, conversationID, &created)
	return actor, created, err
}

// resumeOrCreateActor is resumeActor, which sets *created when it created the actor.
func (h *SubstrateHarness) resumeOrCreateActor(ctx context.Context, conversationID string, created *bool) (*ateapipb.Actor, error) {
	actor, err := h.ateClient.GetActor(ctx, conversationID)
	if err != nil {
		if status.Code(err) != codes.NotFound {
			return nil, fmt.Errorf("failed to look up actor %s: %w", conversationID, err)
		}
		// The use is recorded before the actor exists, so a release that comes later sees it and keeps the ActorTemplate.
		if err := h.useTemplate(ctx, conversationID, h.ateClient.Template()); err != nil {
			return nil, err
		}
		if _, err := h.ateClient.CreateActor(ctx, conversationID); err != nil {
			if status.Code(err) == codes.AlreadyExists {
				// The read was stale, so the next attempt takes the existing actor's path, which reads its ActorTemplate from the actor.
				return nil, fmt.Errorf("actor %s exists although it was read as missing, so the start is retried: %w", conversationID, err)
			}
			return nil, fmt.Errorf("failed to create substrate actor %s: %w", conversationID, err)
		}
		*created = true
		return h.doResumeActor(ctx, conversationID)
	}

	if err := h.useTemplate(ctx, conversationID, actor.GetActorTemplate()); err != nil {
		// An existing actor's use was recorded before it was created, so a release could only pass it by when no record exists, and its ActorTemplate is then lost to it.
		return nil, fmt.Errorf("%w: %w", err, harness.ErrActorLost)
	}
	actor, err = h.recoverActor(ctx, conversationID, actor)
	return actor, lostIfTemplateGone(err)
}

// recoverActor brings conversationID's existing actor, in whatever state Substrate reports, back to RUNNING.
func (h *SubstrateHarness) recoverActor(ctx context.Context, conversationID string, actor *ateapipb.Actor) (*ateapipb.Actor, error) {
	switch actor.GetStatus().GetState() {
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDED, ateapipb.ActorState_ACTOR_STATE_RUNNING:
		// Already resumable as-is.
	case ateapipb.ActorState_ACTOR_STATE_RESUMING:
		// Substrate's ResumeActor is safe to re-enter, so retry it directly.
	case ateapipb.ActorState_ACTOR_STATE_CRASHED, ateapipb.ActorState_ACTOR_STATE_REVERTING:
		// An interrupted revert is re-entered the same way as a fresh one.
		slog.WarnContext(ctx, "crash recovery: actor CRASHED; reverting it to its own last completed checkpoint",
			slog.String("conversation_id", conversationID),
			slog.Int64("actor_version", actor.GetMetadata().GetVersion()),
			slog.String("snapshot", resumedSnapshot(actor.GetStatus()).GetUuid()))
		if err := h.revertActor(ctx, conversationID); err != nil {
			return nil, err
		}
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDING:
		// Substrate's SuspendActor is safe to re-enter, so retry it before giving up.
		if _, err := h.ateClient.SuspendActor(ctx, conversationID); err != nil {
			if status.Code(err) == codes.Aborted {
				// Reverting now could roll back state that the still-running original suspend may commit.
				return nil, fmt.Errorf("actor %s's own suspend is still genuinely in progress (%s); not reverting it while it might still complete: %w", conversationID, err.Error(), err)
			}
			// Substrate crashes an actor whose atelet fails a call for good and keeps it for a retry otherwise, so the suspend is retried and a crash is reverted then.
			return nil, fmt.Errorf("actor %s is stuck SUSPENDING and its suspend failed again, so it is retried: %w", conversationID, err)
		}
	case ateapipb.ActorState_ACTOR_STATE_DELETING:
		// Substrate's DeleteActor releases the actor's snapshots even when its terminate step fails, so a DELETING actor cannot be recovered and its deletion is finished instead.
		slog.WarnContext(ctx, "actor is DELETING because an earlier delete of it never finished; finishing that delete so the next attempt starts from a fresh actor",
			slog.String("conversation_id", conversationID))
		// The deletion names the actor this read found, so a stale read never deletes an actor created since.
		if err := h.ateClient.DeleteActorUID(ctx, conversationID, actor.GetMetadata().GetUid()); err != nil {
			return nil, fmt.Errorf("failed to finish deleting actor %s: %w", conversationID, err)
		}
		if err := h.forgetTemplate(ctx, conversationID); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("actor %s was being deleted and its deletion is now finished; retry to start from a fresh actor", conversationID)
	default:
		// Transient state expected to resolve on its own.
		return nil, fmt.Errorf("actor %s is in state %s, neither resumable nor a recognized stuck state; declining to recover it. Retry later.",
			conversationID, actor.GetStatus().GetState())
	}
	return h.doResumeActor(ctx, conversationID)
}

// revertActor returns conversationID's actor to SUSPENDED at its last completed snapshot, ready for ResumeActor.
func (h *SubstrateHarness) revertActor(ctx context.Context, conversationID string) error {
	if _, err := h.ateClient.RevertActor(ctx, conversationID); err != nil {
		return fmt.Errorf("failed to revert actor %s to its own last snapshot: %w", conversationID, err)
	}
	return nil
}

// doResumeActor calls ResumeActor for conversationID and returns the
// resulting actor.
func (h *SubstrateHarness) doResumeActor(ctx context.Context, conversationID string) (*ateapipb.Actor, error) {
	if err := h.ensureEgressPolicy(ctx, conversationID); err != nil {
		return nil, err
	}
	resumeResp, err := h.ateClient.ResumeActor(ctx, conversationID)
	if err != nil {
		return nil, fmt.Errorf("failed to resume substrate actor %s: %w", conversationID, err)
	}
	actor := resumeResp.Actor
	if actor == nil {
		return nil, fmt.Errorf("received nil actor in response for %s", conversationID)
	}
	return actor, nil
}

// ensureEgressPolicy gives conversationID's actor the harness's current egress policy, which is a no-op if it already has it.
// It runs before every resume so an actor whose first attempt failed after creation still ends up with its policy.
func (h *SubstrateHarness) ensureEgressPolicy(ctx context.Context, conversationID string) error {
	policy := h.EgressPolicy()
	if policy == nil {
		return nil
	}
	// A newer policy may arrive while an older one is written, so the write repeats until the policy it wrote is still the current one.
	for range 5 {
		if err := h.ateClient.EnsureActorEgressPolicy(ctx, conversationID, policy); err != nil {
			return fmt.Errorf("failed to give actor %s its egress policy: %w", conversationID, err)
		}
		current := h.EgressPolicy()
		if protolib.Equal(current, policy) {
			return nil
		}
		policy = current
	}
	return fmt.Errorf("actor %s's egress policy kept changing while it was applied", conversationID)
}

// dialAndWaitHealthy dials actor's assigned worker's HarnessService.
// It CONNECT-tunnels through atenet-router, since a worker pod IP is not
// directly reachable.
func (h *SubstrateHarness) dialAndWaitHealthy(ctx context.Context, conversationID string, actor *ateapipb.Actor) (*grpc.ClientConn, error) {
	var workerPodIP string
	if ips := actor.GetStatus().GetWorkerAssignment().GetWorkerPodIps(); len(ips) > 0 {
		workerPodIP = ips[0]
	}
	if workerPodIP == "" {
		return nil, fmt.Errorf("actor %s has no active worker IP address", conversationID)
	}
	dialTarget := fmt.Sprintf("%s:%d", workerPodIP, h.port)
	dialOpts := h.dialOpts
	viaRouter := ""
	if h.routerCertFile != "" {
		dialTarget = fmt.Sprintf("%s.%s:%d", conversationID, h.namespace, h.port)
		dialOpts = append([]grpc.DialOption{
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				tlsConfig, err := routerTLSConfig(h.routerCertFile, h.routerCAFile)
				if err != nil {
					return nil, err
				}
				return dialThroughRouter(ctx, h.routerAddr, tlsConfig, h.namespace, conversationID, strconv.Itoa(h.port))
			}),
		}, h.dialOpts...)
		viaRouter = fmt.Sprintf(" (via atenet-router %s)", h.routerAddr)
	}
	conn, err := grpc.NewClient("passthrough:///"+dialTarget, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to dial remote harness service at %s%s: %w", dialTarget, viaRouter, err)
	}
	if err := waitForHealthy(ctx, conn, h.resolvedHealthCheckTimeout()); err != nil {
		conn.Close()
		return nil, fmt.Errorf("harness for %s not ready at %s%s: %w", conversationID, dialTarget, viaRouter, err)
	}
	return conn, nil
}

// Start implements Harness interface. It creates/resumes the target actor.
func (h *SubstrateHarness) Start(ctx context.Context, conversationID string, config []byte, resume harness.ResumePoint) (harness.Execution, error) {
	if conversationID == "" {
		return nil, errors.New("SubstrateHarness needs valid conversationID")
	}

	actor, created, err := h.resumeActor(ctx, conversationID)
	if err != nil {
		return nil, err
	}
	if err := h.checkResumed(ctx, conversationID, actor, created, resume); err != nil {
		return nil, err
	}

	conn, err := h.dialAndWaitHealthy(ctx, conversationID, actor)
	if err != nil {
		// Substrate reports this actor RUNNING, yet its harness never became reachable, as when its guest process died inside a sandbox whose worker lives on.
		// Reverting a RUNNING actor terminates its sandbox and returns it to its last completed checkpoint without touching the worker, which may host other actors.
		slog.WarnContext(ctx, "crash recovery: actor RUNNING but unreachable; reverting it to its own last completed checkpoint",
			slog.String("conversation_id", conversationID),
			slog.Int64("actor_version", actor.GetMetadata().GetVersion()),
			slog.String("snapshot", resumedSnapshot(actor.GetStatus()).GetUuid()))
		if revertErr := h.revertActor(ctx, conversationID); revertErr != nil {
			return nil, fmt.Errorf("%w (also failed to revert it: %v)", err, revertErr)
		}
		return nil, fmt.Errorf("substrate actor %s's worker unreachable: %w", conversationID, err)
	}
	incarnation, err := h.checkIncarnation(ctx, conversationID, conn, resume.Incarnation)
	if err != nil {
		conn.Close()
		return nil, err
	}

	return &substrateExecution{
		harness:               h,
		conversationID:        conversationID,
		execID:                uuid.NewString(),
		conn:                  conn,
		client:                proto.NewHarnessServiceClient(conn),
		config:                config,
		suspendActorTimeout:   h.resolvedSuspendActorTimeout(),
		preCheckpointSnapshot: resumedSnapshot(actor.GetStatus()).GetUuid(),
		incarnation:           incarnation,
	}, nil
}

func (h *SubstrateHarness) resolvedSuspendActorTimeout() time.Duration {
	if h.suspendActorTimeout <= 0 {
		return DefaultSuspendActorTimeout
	}
	return h.suspendActorTimeout
}

// waitForHealthy blocks until the harness behind conn reports SERVING via the
// standard gRPC health protocol until timeout. A harness that is reachable
// but does not implement the health service (Unimplemented) is treated as
// ready; connection failures (Unavailable) and NOT_SERVING are retried.
func waitForHealthy(ctx context.Context, conn *grpc.ClientConn, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	client := grpc_health_v1.NewHealthClient(conn)
	const maxBackoff = 2 * time.Second
	backoff := 100 * time.Millisecond
	for {
		resp, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: ""})
		if err == nil && resp.GetStatus() == grpc_health_v1.HealthCheckResponse_SERVING {
			return nil
		}
		if status.Code(err) == codes.Unimplemented {
			// Reachable but no health service: the port is up, proceed.
			return nil
		}
		if err != nil {
			// conn's first connection attempt can fail before the worker is
			// ready (e.g. a 502 from a router proxying to a not-yet-listening
			// backend), pushing its subchannel into its own, much longer
			// reconnect backoff. Reset it so this loop's retry isn't stuck
			// waiting out that timer.
			conn.ResetConnectBackoff()
		}

		select {
		case <-ctx.Done():
			if err != nil {
				return fmt.Errorf("harness not healthy within %s: %w", timeout, err)
			}
			return fmt.Errorf("harness not healthy within %s (last status: %s)", timeout, resp.GetStatus())
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

type substrateExecution struct {
	harness             *SubstrateHarness
	conversationID      string
	execID              string
	conn                *grpc.ClientConn
	client              proto.HarnessServiceClient
	config              []byte
	suspendActorTimeout time.Duration

	// preCheckpointSnapshot is this actor's own external snapshot URI before
	// this turn ran.
	preCheckpointSnapshot string
	// incarnation is the token of the process this turn runs in, which its checkpoint records.
	incarnation string

	mu      sync.Mutex
	pending []*proto.Step
}

func (e *substrateExecution) ID() string {
	return e.execID
}

func (e *substrateExecution) Queue(ctx context.Context, steps ...*proto.Step) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.pending = append(e.pending, steps...)
	return nil
}

func (e *substrateExecution) Run(ctx context.Context, handler harness.Handler) error {
	ctx, span := otel.Tracer("substrate-harness").Start(ctx, "Run")
	defer span.End()

	e.mu.Lock()
	inputs := e.pending
	e.pending = nil
	e.mu.Unlock()

	// Canceling on return also unblocks a Recv DrainStream abandoned when the harness went silent.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := e.client.Connect(ctx)
	if err != nil {
		return fmt.Errorf("failed to open harness service stream: %w", err)
	}

	// Send a HarnessRequest to initiate the turn.
	start := &proto.HarnessRequest{
		ConversationId: e.conversationID,
		AgentId:        e.harness.harnessID,
		Type: &proto.HarnessRequest_Start{
			Start: &proto.HarnessStart{
				AgentConfig: e.config,
				Steps:       inputs,
			},
		},
	}
	// A server that fails before reading the start frame makes Send/CloseSend
	// report io.EOF; the real status is surfaced by DrainStream's Recv below, so
	// only treat non-EOF errors as send failures.
	if err := stream.Send(start); err != nil && err != io.EOF {
		return fmt.Errorf("failed to send harness start: %w", err)
	}

	// Close send direction to trigger server processing.
	if err := stream.CloseSend(); err != nil && err != io.EOF {
		return fmt.Errorf("failed to close stream send direction: %w", err)
	}

	// Drain HarnessResponse frames until the terminal HarnessEnd.
	return harness.DrainHeartbeatStream(ctx, stream, e.execID, handler)
}

func (e *substrateExecution) Checkpoint(ctx context.Context) (harness.Checkpoint, error) {
	slog.InfoContext(ctx, "Suspending SubstrATE actor",
		slog.String("conversation_id", e.conversationID),
		slog.String("exec_id", e.execID),
	)
	start := time.Now()
	timeout := e.suspendActorTimeout
	if timeout <= 0 {
		timeout = DefaultSuspendActorTimeout
	}
	suspendCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	resp, err := e.harness.ateClient.SuspendActor(suspendCtx, e.conversationID)
	elapsed := time.Since(start)
	if err != nil {
		// Diagnostic only: this timeout is set longer than Substrate's own
		// server-side ceiling on SuspendActor, so deadline_exceeded here
		// means Substrate itself gave up first, not that this call was
		// merely slow.
		slog.WarnContext(ctx, "SuspendActor call itself failed or timed out",
			slog.String("conversation_id", e.conversationID),
			slog.String("exec_id", e.execID),
			slog.Duration("elapsed", elapsed),
			slog.Duration("timeout", timeout),
			slog.Bool("deadline_exceeded", errors.Is(suspendCtx.Err(), context.DeadlineExceeded)),
			slog.Any("error", err))
		return harness.Checkpoint{}, fmt.Errorf("failed to suspend substrate actor %s: %w", e.conversationID, err)
	}
	if elapsed > timeout/2 {
		slog.WarnContext(ctx, "SuspendActor call succeeded but took most of its own client-side timeout budget",
			slog.String("conversation_id", e.conversationID),
			slog.String("exec_id", e.execID),
			slog.Duration("elapsed", elapsed),
			slog.Duration("timeout", timeout))
	}
	// An unchanged snapshot here, despite SuspendActor reporting success, means
	// this turn's progress was silently not recorded (e.g. because of worker
	// crash). Returning an error here keeps the turn uncommitted (PENDING),
	// so the caller's retry loop re-attempts the whole turn from a fresh Start.
	st := resp.GetActor().GetStatus()
	snapshot := durableSnapshot(st)
	got := snapshot.GetUuid()
	if got == "" || got == e.preCheckpointSnapshot || snapshot.GetGeneration() != st.GetLastAssignedGeneration() {
		slog.WarnContext(ctx, "SuspendActor reported success but this actor's own durable snapshot did not advance -- treating as a checkpoint failure",
			slog.String("conversation_id", e.conversationID),
			slog.String("exec_id", e.execID),
			slog.String("pre_checkpoint_snapshot", e.preCheckpointSnapshot),
			slog.String("post_checkpoint_snapshot", got))
		return harness.Checkpoint{}, fmt.Errorf("SuspendActor for substrate actor %s reported success but its own durable snapshot did not advance (still %q): this turn's own state was not actually recorded durably", e.conversationID, got)
	}
	// A snapshot without memory can't resume the agent where it left off, so the turn stays uncommitted and is retried.
	if snapshot.GetFidelity() != ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
		return harness.Checkpoint{}, fmt.Errorf("SuspendActor for substrate actor %s recorded snapshot %s with fidelity %s instead of memory", e.conversationID, got, snapshot.GetFidelity())
	}
	// The snapshot's UUID names exactly one snapshot, so it is the checkpoint's ID.
	return harness.Checkpoint{ID: got, Incarnation: e.incarnation}, nil
}

func (e *substrateExecution) Close(ctx context.Context) error {
	if e.conn != nil {
		e.conn.Close()
	}
	return nil
}

// actorTemplateNotFound is the message Substrate's FailedPrecondition starts with when an actor names an ActorTemplate that no longer exists.
const actorTemplateNotFound = "actor template not found"

// lostIfTemplateGone returns err wrapping harness.ErrActorLost when Substrate refused an existing actor because its ActorTemplate is gone, and err as it is otherwise.
// Substrate has no error detail for it, so the message its errActorTemplateNotFound sets is matched.
func lostIfTemplateGone(err error) error {
	var grpcErr interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &grpcErr) {
		return err
	}
	// The status is read from the gRPC error itself, since status.FromError gives a wrapped error the wrapper's whole message.
	if st := grpcErr.GRPCStatus(); st.Code() == codes.FailedPrecondition && strings.HasPrefix(st.Message(), actorTemplateNotFound) {
		return fmt.Errorf("%w: %w", err, harness.ErrActorLost)
	}
	return err
}

// useTemplate records that conversationID's actor runs on template, and returns the refusal when template was released.
func (h *SubstrateHarness) useTemplate(ctx context.Context, conversationID string, template *ateapipb.ObjectRef) error {
	if h.templateUse == nil {
		return nil
	}
	if err := h.templateUse.Use(ctx, conversationID, template); err != nil {
		return fmt.Errorf("actor %s may not run on ActorTemplate %s/%s: %w", conversationID, template.GetAtespace(), template.GetName(), err)
	}
	return nil
}

// forgetTemplate removes the records of conversationID's ActorTemplates and incarnation tokens once its actor is deleted.
func (h *SubstrateHarness) forgetTemplate(ctx context.Context, conversationID string) error {
	if h.incarnations != nil {
		if err := h.incarnations.Forget(ctx, conversationID); err != nil {
			return err
		}
	}
	if h.templateUse == nil {
		return nil
	}
	return h.templateUse.Forget(ctx, conversationID)
}

// resumedSnapshot returns the snapshot an actor with status resumed from, or nil when it booted without one.
// It is Substrate's own choice (snapshotToResume in v1.0.0): the newest snapshot that is on a node or has a completed durable copy.
func resumedSnapshot(status *ateapipb.ActorStatus) *ateapipb.Snapshot {
	return latestSnapshot(status, func(s *ateapipb.Snapshot) bool {
		return s.GetLocality() != "" || s.GetDurableSnapshot().GetState() == ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	})
}

// durableSnapshot returns the newest snapshot of status whose durable copy is completed, or nil if it has none.
func durableSnapshot(status *ateapipb.ActorStatus) *ateapipb.Snapshot {
	return latestSnapshot(status, func(s *ateapipb.Snapshot) bool {
		return s.GetDurableSnapshot().GetState() == ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	})
}

// latestSnapshot returns the snapshot of status with the highest generation among those that match.
func latestSnapshot(status *ateapipb.ActorStatus, matches func(*ateapipb.Snapshot) bool) *ateapipb.Snapshot {
	var latest *ateapipb.Snapshot
	for _, s := range status.GetSnapshots() {
		if matches(s) && (latest == nil || s.GetGeneration() > latest.GetGeneration()) {
			latest = s
		}
	}
	return latest
}

// checkResumed checks that conversationID's actor resumed from the checkpoint resume names with its memory, and never lets one that resumed otherwise run.
// A stale or memoryless resume is reverted before the actor runs or is suspended, since suspending it would make Substrate prune the committed checkpoint for good.
func (h *SubstrateHarness) checkResumed(ctx context.Context, conversationID string, actor *ateapipb.Actor, created bool, resume harness.ResumePoint) error {
	if err := h.checkResumedCheckpoint(ctx, conversationID, actor, created, resume); err != nil {
		return err
	}
	return h.checkResumedMemory(ctx, conversationID, actor)
}

// checkResumedMemory checks that the actor's own snapshot it resumed from holds memory at all, which a fresh reply reports.
// Whether Substrate restored that memory is checkIncarnation's to tell, since Substrate restores less than a snapshot holds without failing.
func (h *SubstrateHarness) checkResumedMemory(ctx context.Context, conversationID string, actor *ateapipb.Actor) error {
	snapshot := resumedSnapshot(actor.GetStatus())
	// A new actor's golden snapshot holds no turn of the conversation, so booting it fresh loses nothing.
	if snapshot == nil || snapshot.GetOwner() != ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR {
		return nil
	}
	if snapshot.GetFidelity() != ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
		return fmt.Errorf("actor %s's snapshot %s holds no memory (fidelity %s), so its committed turns are gone: %w", conversationID, snapshot.GetUuid(), snapshot.GetFidelity(), harness.ErrActorLost)
	}
	return nil
}

// checkIncarnation checks that the process conversationID's actor runs is the one its committed checkpoint captured, and returns that process's token.
// A process holds its token only in memory, so any fresh boot loses it, whatever Substrate's reason was.
// Nothing has run in the process yet, so a mismatch reverts the actor, never running or suspending it, and the start is retried.
func (h *SubstrateHarness) checkIncarnation(ctx context.Context, conversationID string, conn *grpc.ClientConn, committed string) (string, error) {
	if h.incarnations == nil {
		return "", fmt.Errorf("substrate harness %s has no incarnation registry, so it can't check actor %s's process", h.harnessID, conversationID)
	}
	client := proto.NewHarnessServiceClient(conn)
	claim := func(token string) (string, error) {
		resp, err := client.ClaimIncarnation(ctx, &proto.ClaimIncarnationRequest{Token: token})
		if err != nil {
			return "", fmt.Errorf("asking actor %s's process for its incarnation: %w", conversationID, err)
		}
		return resp.GetToken(), nil
	}
	held, err := claim("")
	if err != nil {
		return "", err
	}
	if committed != "" {
		if held == committed {
			return held, nil
		}
		return "", h.revertForeignProcess(ctx, conversationID, held, "the committed checkpoint's process "+committed)
	}
	// Nothing committed a token yet, so a held one can only come from this actor's own uncommitted turn.
	if held != "" {
		owner, err := h.incarnations.Owner(ctx, held)
		if err != nil {
			return "", err
		}
		if owner == conversationID {
			return held, nil
		}
		return "", h.revertForeignProcess(ctx, conversationID, held, "a process of its own")
	}
	token, err := h.incarnations.Issue(ctx, conversationID)
	if err != nil {
		return "", err
	}
	if held, err = claim(token); err != nil {
		return "", err
	}
	if held != token {
		return "", fmt.Errorf("actor %s's process took token %q while it was stamped with %q, so the start is retried", conversationID, held, token)
	}
	return token, nil
}

// revertForeignProcess reverts conversationID's actor, whose process holds held instead of want, and returns the retryable error the start fails with.
func (h *SubstrateHarness) revertForeignProcess(ctx context.Context, conversationID, held, want string) error {
	slog.WarnContext(ctx, "actor's process is not the one its checkpoint captured, so its memory is gone; reverting it and retrying",
		slog.String("conversation_id", conversationID),
		slog.String("held_incarnation", held),
		slog.String("want", want))
	if err := h.revertActor(ctx, conversationID); err != nil {
		return fmt.Errorf("actor %s's process holds incarnation %q instead of %s, and reverting it failed: %w", conversationID, held, want, err)
	}
	return fmt.Errorf("actor %s's process holds incarnation %q instead of %s, so it was reverted to be resumed again", conversationID, held, want)
}

// checkResumedCheckpoint checks that the actor resumed from the checkpoint resume names, or from a newer one of a pending turn.
func (h *SubstrateHarness) checkResumedCheckpoint(ctx context.Context, conversationID string, actor *ateapipb.Actor, created bool, resume harness.ResumePoint) error {
	got := resumedSnapshot(actor.GetStatus()).GetUuid()
	switch {
	case resume.Committed == "" || got == resume.Committed:
		return nil
	case created:
		// Substrate keeps no snapshot older than an actor's newest, so a new actor can never come back to a committed checkpoint.
		return fmt.Errorf("actor %s was created again after checkpoint %s was committed, so that checkpoint is gone: %w", conversationID, resume.Committed, harness.ErrActorLost)
	case resume.Pending && !slices.Contains(resume.Earlier, got):
		// A pending turn's own suspend may have written a newer checkpoint before a crash, which the harness deduplicates the turn on.
		return nil
	}
	slog.WarnContext(ctx, "actor resumed from a checkpoint other than the committed one; reverting it and retrying until Substrate resumes the committed one",
		slog.String("conversation_id", conversationID),
		slog.String("resumed", got),
		slog.String("committed", resume.Committed))
	if err := h.revertActor(ctx, conversationID); err != nil {
		return fmt.Errorf("actor %s resumed checkpoint %q instead of the committed %q, and reverting it failed: %w", conversationID, got, resume.Committed, err)
	}
	return fmt.Errorf("actor %s resumed checkpoint %q instead of the committed %q, so it was reverted to be resumed again", conversationID, got, resume.Committed)
}
