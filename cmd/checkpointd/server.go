// Copyright 2026 Google LLC
// Copyright 2026 checkpointd authors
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

package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/ktock/checkpointd/cmd/checkpointd/relay"
	"github.com/ktock/checkpointd/cmd/checkpointd/session"
	"github.com/ktock/checkpointd/cmd/checkpointd/utils"
	config "github.com/ktock/checkpointd/internal/config/checkpointd"
	"github.com/ktock/checkpointd/internal/controller/eventlog"
	"github.com/ktock/checkpointd/internal/harness/substrate"
	"github.com/ktock/checkpointd/internal/kagent"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

var (
	serveConfigFile                string
	serveAddr                      string
	serveBaseURL                   string
	serveDiscover                  bool
	serveDiscoveryInterval         time.Duration
	serveContextGCInterval         time.Duration
	serveContextRetentionPeriod    time.Duration
	serveSubstrateEndpoint         string
	serveSubstrateCAFile           string
	serveSubstrateTokenFile        string
	serveSubstrateRouterAddr       string
	serveSubstrateRouterCertFile   string
	serveSubstrateRouterCAFile     string
	serveLogRetentionPeriod        time.Duration
	serveLogRetentionSweepInterval time.Duration
	serveLogLevel                  string
	servePodName                   string
	servePodUID                    string
	serveOwnerSalvageInterval      time.Duration
	serveCancelSalvageInterval     time.Duration
	serveEndSalvageInterval        time.Duration
	serveTaskStoreSyncInterval     time.Duration
	serveDiscoverAtespace          string
	serveNamespace                 string
	serveDiscoverKagent            bool
	serveKagentAddr                string
	serveKagentTokenFile           string
	// serveMaxCancellationTurn bounds how many turns a canceled task's compensation may exchange before its session is rewound.
	serveMaxCancellationTurn = -1
)

func init() {
	rootCmd.Flags().StringVar(&serveLogLevel, "log-level", "info", "log level: panic, fatal, error, warn, info, debug, or trace")
	rootCmd.Flags().StringVar(&serveConfigFile, "config", "/etc/checkpointd/checkpointd.yaml", "Path to the configuration file")
	rootCmd.Flags().StringVar(&serveAddr, "addr", ":80", "address to serve on")
	rootCmd.Flags().StringVar(&serveBaseURL, "base-url", "http://localhost:80", "this server's own externally-reachable base URL, stamped into each agent's AgentCard (e.g. http://checkpointd.<namespace>.svc:80)")
	rootCmd.Flags().BoolVar(&serveDiscover, "discover", false, "discover agents from Agent Substrate ActorTemplates, listed through the Control API, instead of the config file")
	rootCmd.Flags().BoolVar(&serveDiscoverKagent, "discover-kagent", false, "discover agents from kagent Agents whose Harness delegates them to checkpointd, together with --discover if it is set, instead of from the config file. Each agent's ID is its kagent namespace/name, and a context's session ends when kagent deletes its Session instead of after --context-retention-period")
	rootCmd.Flags().StringVar(&serveKagentTokenFile, "kagent-token-file", kagent.DefaultTokenFile, "file holding checkpointd's ServiceAccount token for kagent's audience, which --discover-kagent authenticates to kagent's gRPC API with")
	rootCmd.Flags().StringVar(&serveKagentAddr, "kagent-addr", "kagent-controller.kagent.svc:8083", "kagent's gRPC API address, where --discover-kagent publishes each committed turn of an agent's task to kagent's TaskStore")
	rootCmd.Flags().StringVar(&serveDiscoverAtespace, "discover-atespace", "", "the Agent Substrate atespace --discover lists ActorTemplates from; empty discovers agents from every atespace")
	rootCmd.Flags().StringVar(&serveNamespace, "namespace", "", "the Kubernetes namespace checkpointd's own pods run in, where the salvage loop looks up the pods that own sessions; empty reads it from the namespace file Kubernetes mounts next to the service account token")
	rootCmd.Flags().DurationVar(&serveDiscoveryInterval, "discovery-interval", 30*time.Second, "how often to rerun discovery when --discover or --discover-kagent is set")
	rootCmd.Flags().DurationVar(&serveContextGCInterval, "context-gc-interval", 30*time.Second, "how often checkpointd checks for contexts that are over, and ends their sessions")
	rootCmd.Flags().DurationVar(&serveContextRetentionPeriod, "context-retention-period", 24*time.Hour, "how long a context's session, together with its actors, stays after the context's last task ended. The session then ends, and the context takes no new task. Ignored with --discover-kagent")
	rootCmd.Flags().StringVar(&serveSubstrateEndpoint, "substrate-endpoint", "", "Agent Substrate Control API address each discovered agent's harness dials; empty uses the ate package's own default")
	rootCmd.Flags().StringVar(&serveSubstrateCAFile, "substrate-ca-file", "", "PEM file with the Agent Substrate Control API's trust bundle (e.g. a mounted clusterTrustBundle projected volume), used to verify its server certificate; empty trusts any certificate, which is only appropriate for local testing.")
	rootCmd.Flags().StringVar(&serveSubstrateTokenFile, "substrate-token-file", "/var/run/secrets/ate-system/token", "bearer token file for the Agent Substrate Control API, re-read on every call")
	rootCmd.Flags().StringVar(&serveSubstrateRouterAddr, "substrate-router-addr", "atenet-router.ate-system.svc:8444", "atenet-router's in-cluster mTLS CONNECT-ingress address, used to reach actor worker ports when --substrate-router-cert-file is set")
	rootCmd.Flags().StringVar(&serveSubstrateRouterCertFile, "substrate-router-cert-file", "", "PEM credential bundle (a podidentity.podcert.ate.dev pod certificate and its key) atenet-router admits, re-read on every dial; set, workers are CONNECT-tunneled through atenet-router, as a real cluster's NetworkPolicy requires, and unset, they are dialed directly (local/testing)")
	rootCmd.Flags().StringVar(&serveSubstrateRouterCAFile, "substrate-router-ca-file", "", "PEM file with the trust bundle atenet-router's serving certificate chains to (the servicedns.podcert.ate.dev clusterTrustBundle); empty uses the system roots")
	rootCmd.Flags().DurationVar(&serveLogRetentionPeriod, "log-retention-period", 0, "how long to keep a session's history after the session ended. 0 (default) disables retention and keeps every session's history forever")
	rootCmd.Flags().DurationVar(&serveLogRetentionSweepInterval, "log-retention-sweep-interval", time.Hour, "how often to check for expired session history when --log-retention-period is set")
	rootCmd.Flags().StringVar(&servePodName, "pod-name", "", "this replica's own stable identity, durably recorded as each session's owner so ownership survives a restart under the same identity -- pass the pod's own name via the Kubernetes Downward API. Required when the event log is Postgres-backed (multi-replica); ignored for SQLite (single-replica only), which records a fixed owner identity instead")
	rootCmd.Flags().StringVar(&servePodUID, "pod-uid", "", "this replica's own pod's Kubernetes UID (Downward API metadata.uid), durably recorded as each session's owner alongside --pod-name. Required when the event log is Postgres-backed (multi-replica); ignored for SQLite, same as --pod-name")
	rootCmd.Flags().IntVar(&serveMaxCancellationTurn, "max-cancellation-turn", -1, "how many turns the compensation of a canceled task may exchange after checkpointd delivered the cancellation, before the context's session is rewound to take its next message. 0 rewinds the session without delivering the cancellation, and -1 lets the compensation finish")
	rootCmd.Flags().DurationVar(&serveOwnerSalvageInterval, "owner-salvage-interval", time.Minute, "how often this instance scans for sessions whose recorded owner pod no longer exists (crashed, evicted, or force-deleted without a graceful drain, only with --pod-name and --pod-uid), and claims and resumes each")
	rootCmd.Flags().DurationVar(&serveCancelSalvageInterval, "cancellation-salvage-interval", time.Minute, "how often this instance scans for sessions nobody owns whose current task has a cancellation request, and claims and resumes each to serve it; CancelTask also starts this instance's scan at once")
	rootCmd.Flags().DurationVar(&serveEndSalvageInterval, "termination-salvage-interval", time.Minute, "how often this instance scans for sessions nobody owns that are marked to end, and claims and resumes each to finish its teardown; ending a context also starts this instance's scan at once")
	rootCmd.Flags().DurationVar(&serveTaskStoreSyncInterval, "task-store-sync-interval", 30*time.Second, "how often this instance scans for sessions nobody owns whose task store is behind their event log, such as after the task store was unreachable, and claims each to publish what the store lacks")
}

func runServe(cmd *cobra.Command, args []string) error {
	level, err := logrus.ParseLevel(serveLogLevel)
	if err != nil {
		return fmt.Errorf("invalid --log-level %q: %w", serveLogLevel, err)
	}
	setLogLevel(level)

	ctx, cancel := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	cfg, err := config.LoadFromFile(serveConfigFile)
	if err != nil {
		return fmt.Errorf("loading config %q: %w", serveConfigFile, err)
	}
	if serveContextRetentionPeriod < 0 {
		return fmt.Errorf("invalid --context-retention-period %s: want 0 or more", serveContextRetentionPeriod)
	}
	if serveMaxCancellationTurn < -1 {
		return fmt.Errorf("invalid --max-cancellation-turn %d: want -1 or more", serveMaxCancellationTurn)
	}
	singleReplica := cfg.EventLog.PostgresConfig.DSN == ""
	if !singleReplica && (servePodName == "" || servePodUID == "") {
		return fmt.Errorf("--pod-name and --pod-uid are both required when eventlog is Postgres-backed (multi-replica)")
	}
	if singleReplica {
		// A single replica owns sessions under a fixed identity, so an ownership claim means the same in both modes.
		servePodName, servePodUID = singleReplicaOwner, singleReplicaOwner
	}
	ctrlOpts := substrate.ControlAPIOptions{
		CAFile:         serveSubstrateCAFile,
		TokenFile:      serveSubstrateTokenFile,
		RouterAddr:     serveSubstrateRouterAddr,
		RouterCertFile: serveSubstrateRouterCertFile,
		RouterCAFile:   serveSubstrateRouterCAFile,
	}

	c, el, ctrlOpts, err := newController(ctx, cfg, ctrlOpts)
	if err != nil {
		return fmt.Errorf("creating controller: %w", err)
	}
	defer c.Close()

	db, dialect, ok := eventlog.SQLDB(el)
	if !ok {
		return fmt.Errorf("checkpointd requires a SQL-backed event log (sqlite or postgres), not %T", el)
	}
	ss, err := session.New(ctx, relay.Relayer{Controller: c, Log: el}, db, dialect, servePodName, servePodUID)
	if err != nil {
		return fmt.Errorf("creating session store: %w", err)
	}
	relay.SetMaxCancellationTurn(serveMaxCancellationTurn)

	// Agents are registered before any session is resumed, because resuming a session looks its harness up by name.
	discovery := newDiscoveryChain(c.Registry())
	if serveDiscover {
		disc, err := newDiscoveryClient(serveSubstrateEndpoint, ctrlOpts)
		if err != nil {
			return fmt.Errorf("creating discovery client: %w", err)
		}
		defer disc.Close()
		discovery.register(templateDiscovery(disc, serveDiscoverAtespace, serveSubstrateEndpoint, ctrlOpts))
	}
	// recorder records the task status of every session.
	var recorder session.Recorder
	var retention sessionRetention
	// releases answers kagent's question about ActorTemplates, which kagent mode always serves.
	var releases *kagent.Releases
	if !serveDiscoverKagent {
		// Without kagent, checkpointd_tasks holds the tasks checkpointd serves.
		if recorder, err = newSQLTaskRecorder(db, dialect); err != nil {
			return fmt.Errorf("creating task recorder: %w", err)
		}
		retention = newIdleRetention(ss, recorder, serveContextRetentionPeriod)
	}
	if serveDiscoverKagent {
		kagentStore, err := kagent.NewRemoteTaskStore(serveKagentAddr, serveKagentTokenFile)
		if err != nil {
			return fmt.Errorf("creating kagent TaskStore client: %w", err)
		}
		defer kagentStore.Close()
		kagentDiscovery, err := kagent.NewDiscovery(ctx, serveDiscoverAtespace, serveSubstrateEndpoint, ctrlOpts, db, serveKagentAddr, serveKagentTokenFile)
		if err != nil {
			return fmt.Errorf("creating kagent discovery: %w", err)
		}
		defer kagentDiscovery.Close()
		releases = kagentDiscovery.Releases()
		discovery.register(kagentDiscovery.Discover)
		recorder = kagentStore
		// A kagent Session is one A2A context, so its session lives until kagent deletes the Session.
		retention = kagent.NewContextGC(&serverRequestHandler{sessions: ss, recorder: recorder}, kagentStore)
	}
	var cards *agentCardStore
	if discovery.empty() {
		agentCards := make(map[string]*config.AgentCardConfig, len(cfg.Registry.Substrate))
		for _, sc := range cfg.Registry.Substrate {
			if sc.AgentCard == nil {
				return fmt.Errorf("substrate harness %q: agent_card is required", sc.ID)
			}
			agentCards[sc.ID] = sc.AgentCard
		}
		cards = newAgentCardStore(agentCards)
	} else {
		if err := discovery.pass(ctx); err != nil {
			return fmt.Errorf("initial agent discovery: %w", err)
		}
		cards = discovery.cards
		go discovery.run(ctx, serveDiscoveryInterval)
		// A Session can be pinned to a revision kagent prepared after the last pass, so a missing harness runs a pass at once.
		c.Registry().SetMissHandler(func(id string) {
			refreshCtx, cancel := context.WithTimeout(ctx, discoveryRefreshTimeout)
			defer cancel()
			if err := discovery.refresh(refreshCtx); err != nil {
				utils.Infof("discovery: looking for harness %q: %v", id, err)
			}
		})
	}

	mux := buildServerMux(cards, serveBaseURL, ss, recorder)
	if releases != nil {
		// kagent asks before it deletes a revision's ActorTemplate, and once checkpointd lets it, no actor starts on that ActorTemplate again.
		withReleases := http.NewServeMux()
		withReleases.Handle("/", mux)
		withReleases.Handle(kagent.ReleasePath, releases)
		mux = withReleases
	}

	srv := &http.Server{Addr: serveAddr, Handler: checkTransportPreconditions(mux)}
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		// Stop accepting new work first, then wait for every session this
		// instance still runs to stop, and a session that is only retrying leaves its claim to the orphan salvage.
		ss.StartDrain()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = srv.Shutdown(shutdownCtx)
		cancel()
		if singleReplica {
			// No other replica takes over a single replica's sessions, so it doesn't wait for them.
			return
		}
		for {
			n := ss.Active()
			if n == 0 {
				return
			}
			utils.Infof("drain: waiting for %d running session(s) to finish", n)
			time.Sleep(3 * time.Second)
		}
	}()

	ln, err := net.Listen("tcp", serveAddr)
	if err != nil {
		return err
	}
	utils.Infof("server listening on %s", serveAddr)
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	// Sessions are resumed only once agents can reach this server at --base-url, because a resumed agent fetches other agents' cards from it right away.
	if !waitForBaseURL(ctx, serveBaseURL, baseURLReachableTimeout, baseURLProbeInterval) {
		if ctx.Err() != nil {
			<-shutdownDone
			return nil
		}
		_ = srv.Close()
		return fmt.Errorf("--base-url %s did not answer within %s, so agents could not fetch agent cards from it", serveBaseURL, baseURLReachableTimeout)
	}

	if err := ss.Resume(ctx, recorder); err != nil {
		return fmt.Errorf("resuming server sessions: %w", err)
	}
	ss.MarkResumed()

	utils.Infof("pod %s (uid %s): starting the salvage loops (owner interval %s, cancellation interval %s, termination interval %s)", servePodName, servePodUID, serveOwnerSalvageInterval, serveCancelSalvageInterval, serveEndSalvageInterval)
	// A single replica has no other replica whose sessions it salvages, so it only serves cancellation requests of the sessions nobody owns.
	if !singleReplica {
		checker, err := newPodExistenceChecker()
		if err != nil {
			return fmt.Errorf("creating salvage pod existence checker: %w", err)
		}
		namespace, err := ownNamespace(serveNamespace, serviceAccountNamespaceFile)
		if err != nil {
			return fmt.Errorf("salvage needs the namespace of checkpointd's own pods: %w", err)
		}
		go runSweepLoop(ctx, "owner salvage", func(ctx context.Context) (int, error) {
			return ss.Salvage(ctx, recorder, checker, namespace)
		}, serveOwnerSalvageInterval, nil, ss.Draining)
	}
	// The task store only follows the event log, so this loop catches it up on whatever a released session published while it was unreachable.
	go runSweepLoop(ctx, "task store sync", func(ctx context.Context) (int, error) {
		return ss.SyncTaskStore(ctx, recorder)
	}, serveTaskStoreSyncInterval, nil, ss.Draining)
	go runSweepLoop(ctx, "cancellation salvage", func(ctx context.Context) (int, error) {
		return ss.ServeCancellations(ctx, recorder)
	}, serveCancelSalvageInterval, ss.Wake(), ss.Draining)
	go runSweepLoop(ctx, "termination salvage", func(ctx context.Context) (int, error) {
		return ss.ServeTerminations(ctx, recorder)
	}, serveEndSalvageInterval, ss.TerminationWake(), ss.Draining)

	// Sessions end only after resuming, so retention never claims a session this replica still has to resume.
	go retention.Run(ctx, serveContextGCInterval)

	if serveLogRetentionPeriod > 0 {
		go runRetentionLoop(ctx, ss, recorder, serveLogRetentionPeriod, serveLogRetentionSweepInterval)
	}

	if err := <-serveErr; err != nil && err != http.ErrServerClosed {
		return err
	}
	<-shutdownDone
	return nil
}

// singleReplicaOwner is the owner identity a single replica records on the sessions it owns.
const singleReplicaOwner = "local"

// discoveryRefreshTimeout bounds the discovery pass a missing harness runs.
const discoveryRefreshTimeout = 30 * time.Second

// baseURLReachableTimeout bounds how long startup waits for this server to answer at --base-url.
const baseURLReachableTimeout = 30 * time.Second

// baseURLProbeInterval is how often startup probes --base-url while waiting.
const baseURLProbeInterval = 500 * time.Millisecond

// waitForBaseURL polls baseURL's /ready until it answers 200, and reports whether that happened before timeout or ctx ended.
func waitForBaseURL(ctx context.Context, baseURL string, timeout, interval time.Duration) bool {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	client := &http.Client{Timeout: 2 * time.Second}
	url := strings.TrimSuffix(baseURL, "/") + "/ready"
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return false
		}
		if resp, err := client.Do(req); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return true
			}
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(interval):
		}
	}
}

// agentCardStore holds the current set of externally exposed agents'
// config.AgentCardConfig, keyed by agent id.
type agentCardStore struct {
	v atomic.Pointer[map[string]*config.AgentCardConfig]
	// rediscover, when set, runs a fresh discovery pass.
	rediscover func(context.Context) error
}

func newAgentCardStore(initial map[string]*config.AgentCardConfig) *agentCardStore {
	s := &agentCardStore{}
	if initial != nil {
		s.store(initial)
	}
	return s
}

func (s *agentCardStore) store(cards map[string]*config.AgentCardConfig) {
	s.v.Store(&cards)
}

// get returns name's config.AgentCardConfig and whether it's currently known.
func (s *agentCardStore) get(name string) (*config.AgentCardConfig, bool) {
	m := s.v.Load()
	if m == nil {
		return nil, false
	}
	c, ok := (*m)[name]
	return c, ok
}

// lookup is get, except that an unknown name first triggers a fresh discovery pass, so a just-created agent is found.
func (s *agentCardStore) lookup(ctx context.Context, name string) (*config.AgentCardConfig, bool) {
	if c, ok := s.get(name); ok || s.rediscover == nil {
		return c, ok
	}
	if err := s.rediscover(ctx); err != nil {
		utils.Infof("discovery: looking for agent %q: %v", name, err)
	}
	return s.get(name)
}

// ready reports whether the store has completed its first sync, whether or
// not that sync actually found any agents -- for --discover, that's its
// first pass (run synchronously before this server ever starts accepting
// connections); for a static --config list, this is true from the moment
// the server starts serving at all.
func (s *agentCardStore) ready() bool {
	return s.v.Load() != nil
}

// Each agent's requests are served by its own serverRequestHandler, which records task status with recorder.
func buildServerMux(cards *agentCardStore, baseURL string, ss *session.SessionsManager, recorder session.Recorder) http.Handler {
	mux := http.NewServeMux()
	base := strings.TrimSuffix(baseURL, "/")

	// /ready is a Kubernetes readinessProbe target: 200 once cards.ready(),
	// 503 otherwise.
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		if !cards.ready() {
			http.Error(w, "no agents discovered/configured yet", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	// /healthz is a Kubernetes livenessProbe target: a bounded-time DB ping,
	// so a hung instance (e.g. a wedged connection pool) fails fast instead
	// of hanging the probe itself.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		if err := ss.Ping(ctx); err != nil {
			http.Error(w, fmt.Sprintf("database unreachable: %v", err), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	mux.HandleFunc("/agents/{name}"+a2asrv.WellKnownAgentCardPath, func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		content, ok := cards.lookup(r.Context(), name)
		if !ok {
			http.NotFound(w, r)
			return
		}
		card := buildAgentCard(content, name, base+"/agents/"+name+"/")
		a2asrv.NewStaticAgentCardHandler(card).ServeHTTP(w, r)
	})
	serveAgent := func(w http.ResponseWriter, r *http.Request, name string) {
		if _, ok := cards.lookup(r.Context(), name); !ok {
			http.NotFound(w, r)
			return
		}
		a2asrv.NewJSONRPCHandler(&serverRequestHandler{agent: name, sessions: ss, recorder: recorder}).ServeHTTP(w, r)
	}
	mux.HandleFunc("/agents/{name}/", func(w http.ResponseWriter, r *http.Request) {
		serveAgent(w, r, r.PathValue("name"))
	})
	// A kagent Agent's ID is its namespace/name, the same path kagent's gateway serves it at.
	mux.HandleFunc("/agents/{namespace}/{name}/", func(w http.ResponseWriter, r *http.Request) {
		serveAgent(w, r, r.PathValue("namespace")+"/"+r.PathValue("name"))
	})
	return mux
}
