// Command control-plane is the nmonit control-plane daemon.
//
// It exposes two surfaces:
//
//   - gRPC AgentService on --grpc-addr (default :9000) for registered agents.
//   - HTTP REST API on --http-addr (default :8080) for /health, /api/v1/nodes,
//     and /metrics.
//
// Domain code lives in internal packages:
//
//   - internal/registry — node state, heartbeat accounting, stale cleanup.
//   - internal/agent    — gRPC handlers + auth + input validation.
//   - internal/restapi  — HTTP handlers, response shapes, summary mappings.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	computev1 "github.com/ParadoxFuzzle/control-plane/gen/compute/v1"
	"github.com/ParadoxFuzzle/control-plane/internal/agent"
	"github.com/ParadoxFuzzle/control-plane/internal/metrics"
	"github.com/ParadoxFuzzle/control-plane/internal/pool"
	"github.com/ParadoxFuzzle/control-plane/internal/registry"
	"github.com/ParadoxFuzzle/control-plane/internal/restapi"
	"github.com/ParadoxFuzzle/control-plane/internal/tlsreload"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
)

// loadNodeTLS reads the node-direction TLS material from disk.
func loadNodeTLS(caPath, certPath, keyPath, serverName string) (*pool.TLSOptions, error) {
	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		return nil, fmt.Errorf("read --node-ca-cert: %w", err)
	}
	opts := &pool.TLSOptions{CACertPEM: caPEM, ServerName: serverName}

	if certPath != "" || keyPath != "" {
		if certPath == "" || keyPath == "" {
			return nil, errors.New("--node-client-cert and --node-client-key must be supplied together")
		}
		if opts.ClientCertPEM, err = os.ReadFile(certPath); err != nil {
			return nil, fmt.Errorf("read --node-client-cert: %w", err)
		}
		if opts.ClientKeyPEM, err = os.ReadFile(keyPath); err != nil {
			return nil, fmt.Errorf("read --node-client-key: %w", err)
		}
	}
	return opts, nil
}

func main() {
	var (
		grpcAddr          = flag.String("grpc-addr", ":9000", "gRPC listen address")
		httpAddr          = flag.String("http-addr", ":8080", "REST API listen address")
		nodeID            = flag.String("node-id", "", "Node ID (defaults to hostname)")
		logLevel          = flag.String("log-level", "info", "Log level")
		bootstrap         = flag.Bool("bootstrap", false, "Bootstrap new cluster")
		agentToken        = flag.String("agent-token", "", "Shared secret for agent authentication (empty = no auth)")
		apiKey            = flag.String("api-key", "", "API key for REST auth (empty = no auth)")
		tlsCert           = flag.String("tls-cert", "", "Path to TLS server certificate (PEM)")
		tlsKey            = flag.String("tls-key", "", "Path to TLS server private key (PEM)")
		tlsCACert         = flag.String("tls-ca-cert", "", "Path to CA certificate for mTLS (PEM). If set, requires client certs.")
		requireTLS        = flag.Bool("require-tls", false, "Refuse startup unless TLS is configured (production safety)")
		tlsReloadInterval = flag.Duration("tls-reload-interval", 60*time.Second, "Interval for polling TLS cert files for changes (0 = disable hot-reload)")

		// TLS for the control-plane -> agent (NodeService) direction.
		nodeCACert        = flag.String("node-ca-cert", "", "CA bundle (PEM) that signed node certificates; enables TLS to agents' NodeService")
		nodeClientCert    = flag.String("node-client-cert", "", "Client certificate (PEM) for mTLS to agents (requires --node-ca-cert)")
		nodeClientKey     = flag.String("node-client-key", "", "Client private key (PEM) for mTLS to agents (requires --node-ca-cert)")
		nodeTLSServerName = flag.String("node-tls-server-name", "", "Override the TLS server name used for every node (default: each node's address host)")

		// Lifetime of the per-node credentials agents present on NodeService.
		nodeTokenTTL = flag.Duration("node-token-ttl", 24*time.Hour, "Lifetime of a per-node credential (0 = never expires); expired nodes re-register automatically")
	)
	flag.Parse()

	level, _ := zerolog.ParseLevel(*logLevel)
	zerolog.SetGlobalLevel(level)
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr})

	if *nodeID == "" {
		h, _ := os.Hostname()
		*nodeID = h
	}

	clusterID := "cluster-001"
	if *bootstrap {
		clusterID = "cluster-" + uuid.NewString()
	}

	leaderAddr := *grpcAddr
	if leaderAddr == ":9000" || leaderAddr == "" {
		leaderAddr = "localhost:9000"
	}

	log.Info().
		Str("node_id", *nodeID).
		Str("grpc_addr", *grpcAddr).
		Str("http_addr", *httpAddr).
		Bool("bootstrap", *bootstrap).
		Bool("auth_enabled", *agentToken != "" || *apiKey != "").
		Str("cluster_id", clusterID).
		Msg("compute-control-plane starting")

	reg := registry.NewNodeRegistry()

	// The pool is what turns the registry into a cluster: it dials each node's
	// NodeService to run tasks and reserve real RAM/VRAM on that machine.
	resourcePool := pool.New(reg, *agentToken)
	defer resourcePool.Close()

	if *nodeCACert != "" {
		nodeTLS, err := loadNodeTLS(*nodeCACert, *nodeClientCert, *nodeClientKey, *nodeTLSServerName)
		if err != nil {
			log.Fatal().Err(err).Msg("failed to configure node TLS")
		}
		if err := resourcePool.SetNodeTLS(nodeTLS); err != nil {
			log.Fatal().Err(err).Msg("failed to configure node TLS")
		}
		log.Info().
			Bool("mtls", *nodeClientCert != "").
			Msg("TLS enabled for control plane -> agent calls")
	} else if *nodeClientCert != "" || *nodeClientKey != "" {
		log.Fatal().Msg("--node-client-cert/--node-client-key require --node-ca-cert")
	} else {
		log.Warn().Msg("node TLS not configured — control plane -> agent calls are plaintext")
	}

	cleanupCtx, cleanupCancel := context.WithCancel(context.Background())
	defer cleanupCancel()
	go reg.StaleNodeCleanup(cleanupCtx, 30*time.Second)

	grpcLis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatal().Err(err).Msg("failed to listen gRPC")
	}

	var tlsEnabled bool
	switch {
	case *tlsCert == "" && *tlsKey == "":
		if *tlsCACert != "" {
			log.Fatal().Msg("--tls-ca-cert requires --tls-cert and --tls-key")
		}
		if *requireTLS {
			log.Fatal().Msg("--require-tls is set but no TLS credentials were provided; refusing to start with plaintext")
		}
		tlsEnabled = false
	case *tlsCert == "" || *tlsKey == "":
		log.Fatal().Msg("both --tls-cert and --tls-key must be provided together")
	default:
		tlsEnabled = true
	}

	if !tlsEnabled {
		log.Warn().Msg("TLS not configured — gRPC running with plaintext (insecure)")
	}

	var reloader *tlsreload.CertReloader
	if tlsEnabled {
		var err error
		reloader, err = tlsreload.New(*tlsCert, *tlsKey, *tlsCACert)
		if err != nil {
			log.Fatal().Err(err).Msg("failed to load TLS credentials")
		}

		log.Info().
			Bool("mtls", *tlsCACert != "").
			Dur("reload_interval", *tlsReloadInterval).
			Msg("TLS enabled for gRPC + HTTPS servers")

		if *tlsReloadInterval > 0 {
			go reloader.Watch(context.Background(), *tlsReloadInterval)
		}
	}

	grpcOpts := []grpc.ServerOption{
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle:     5 * time.Minute,
			MaxConnectionAge:      30 * time.Minute,
			MaxConnectionAgeGrace: 10 * time.Second,
			Time:                  10 * time.Second,
			Timeout:               5 * time.Second,
		}),
		// Chain ordering is significant: grpc.ChainUnaryInterceptor runs
		// the leftmost interceptor first, on the outermost layer. This
		// ordering records metrics AROUND the auth interceptor, so
		// auth-rejected calls (Unauthenticated / PermissionDenied) STILL
		// appear in the request-counter AND the request-latency histogram.
		// Swapping the order would silently make auth abuse invisible on
		// the dashboard. Enforced by interceptor_test.go.
		grpc.ChainUnaryInterceptor(
			metrics.UnaryServerInterceptor(),
			agent.AuthUnaryInterceptorFor(*agentToken),
		),
		grpc.StreamInterceptor(metrics.StreamServerInterceptor()),
	}
	if tlsEnabled {
		grpcCfg := &tls.Config{
			MinVersion:         tls.VersionTLS13,
			GetConfigForClient: reloader.GetConfigForClient,
		}
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(grpcCfg)))
	}

	grpcServer := grpc.NewServer(grpcOpts...)
	agentServer := agent.NewAgentServer(reg, resourcePool, clusterID, leaderAddr, *agentToken)
	agentServer.SetNodeTokenTTL(*nodeTokenTTL)
	computev1.RegisterAgentServiceServer(grpcServer, agentServer)

	go func() {
		log.Info().Str("addr", *grpcAddr).Msg("gRPC server starting")
		if err := grpcServer.Serve(grpcLis); err != nil {
			log.Fatal().Err(err).Msg("gRPC server failed")
		}
	}()

	api := restapi.NewAPIServer(reg, resourcePool, *apiKey, tlsEnabled)
	mux := http.NewServeMux()
	mux.HandleFunc("/health", api.HealthHandler)
	mux.HandleFunc("/api/v1/nodes", api.RequireAPIKey(api.NodesHandler))
	// Invalidate one node's pooled-resource credential; it re-registers itself.
	mux.HandleFunc("POST /api/v1/nodes/{id}/revoke", api.RequireAPIKey(api.RevokeNodeCredentialHandler))
	mux.Handle("/metrics", api.RequireAPIKey(metrics.Handler().ServeHTTP))

	// Pooled capacity and cross-node execution/memory.
	mux.HandleFunc("GET /api/v1/pool", api.RequireAPIKey(api.PoolHandler))
	mux.HandleFunc("GET /api/v1/allocations", api.RequireAPIKey(api.AllocationsHandler))
	mux.HandleFunc("POST /api/v1/allocations/memory", api.RequireAPIKey(api.AllocateMemoryHandler))
	mux.HandleFunc("POST /api/v1/allocations/gpu", api.RequireAPIKey(api.AllocateVRAMHandler))
	mux.HandleFunc("DELETE /api/v1/allocations/{id}", api.RequireAPIKey(api.FreeAllocationHandler))
	mux.HandleFunc("POST /api/v1/allocations/{id}/write", api.RequireAPIKey(api.WriteMemoryHandler))
	mux.HandleFunc("POST /api/v1/allocations/{id}/read", api.RequireAPIKey(api.ReadMemoryHandler))
	mux.HandleFunc("GET /api/v1/tasks", api.RequireAPIKey(api.TasksHandler))
	mux.HandleFunc("POST /api/v1/tasks", api.RequireAPIKey(api.SubmitTaskHandler))
	mux.HandleFunc("GET /api/v1/tasks/{id}", api.RequireAPIKey(api.TaskStatusHandler))
	mux.HandleFunc("GET /api/v1/tasks/{id}/output", api.RequireAPIKey(api.TaskOutputHandler))
	mux.HandleFunc("DELETE /api/v1/tasks/{id}", api.RequireAPIKey(api.CancelTaskHandler))

	httpServer := &http.Server{
		Addr:              *httpAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	if tlsEnabled {
		httpServer.TLSConfig = &tls.Config{
			MinVersion:     tls.VersionTLS13,
			GetCertificate: reloader.GetCertificate,
		}
	}

	go func() {
		if tlsEnabled {
			log.Info().Str("addr", *httpAddr).Msg("HTTPS API starting")
			// Pass empty cert/key — the server uses TLSConfig.GetCertificate.
			if err := httpServer.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
				log.Fatal().Err(err).Msg("HTTPS server failed")
			}
		} else {
			log.Info().Str("addr", *httpAddr).Msg("HTTP API starting (plaintext)")
			if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatal().Err(err).Msg("HTTP server failed")
			}
		}
	}()

	log.Info().Msg("compute-control-plane initialized and ready")

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
shutdown:
	for {
		sig := <-sigCh
		switch sig {
		case syscall.SIGHUP:
			if reloader != nil {
				log.Info().Msg("SIGHUP received, reloading TLS certificates")
				reloader.Reload()
			}
			continue
		default:
			log.Info().Str("signal", sig.String()).Msg("shutting down")
			break shutdown
		}
	}

	// Heartbeat RPCs are long-lived streams.  A plain GracefulStop would wait
	// forever for agents that keep their stream open, so bound the grace period
	// and force-close any remaining connections afterwards.
	grpcStopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(grpcStopped)
	}()
	select {
	case <-grpcStopped:
	case <-time.After(5 * time.Second):
		log.Warn().Msg("gRPC graceful shutdown timed out; forcing stop")
		grpcServer.Stop()
		<-grpcStopped
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Warn().Err(err).Msg("HTTP server forced to shutdown")
	}

	// Closing pooled node connections does not release node-side leases; agents
	// keep their allocations until freed or the agent exits.
	resourcePool.Close()

	log.Info().Msg("shutdown complete")
}
