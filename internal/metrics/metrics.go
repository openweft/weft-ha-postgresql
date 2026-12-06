// Package metrics exposes Prometheus metrics on a port separate from the role
// API, so a scrape handler hang can never stall the reconcile loop or the
// router's primary probe.
package metrics

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metric vectors are package-level so any subsystem can update them.
var (
	// NodeRole reports the current role (0=unknown, 1=primary, 2=replica).
	NodeRole = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "weft_ha_postgresql",
		Name:      "node_role",
		Help:      "Current replication role of the node (0=unknown, 1=primary, 2=replica).",
	}, []string{"node"})

	// FailoversTotal counts failovers this agent has driven.
	FailoversTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "weft_ha_postgresql",
		Name:      "failovers_total",
		Help:      "Total number of failovers this agent has driven.",
	})

	// SyncCommitOverrides counts pg_db_role_setting entries that set
	// synchronous_commit below on for a role or database: commits made under
	// them are acknowledged without reaching a synchronous standby, so RPO 0
	// does not cover them.
	SyncCommitOverrides = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "weft_ha_postgresql",
		Name:      "sync_commit_overrides",
		Help:      "Per-role or per-database synchronous_commit settings below on (outside the RPO 0 contract).",
	})

	// WALGateClosed is 1 while this standby announces LSN 0 because it has not
	// finished replaying the WAL it already holds (it cannot vouch for a
	// position and is not electable), 0 otherwise.
	WALGateClosed = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "weft_ha_postgresql",
		Name:      "wal_gate_closed",
		Help:      "1 while the standby still replays local WAL or cannot read the gate and announces LSN 0 (not electable).",
	})

	// TimelineRefusals counts the times a standby without a receiver announced
	// timeline 0 because no trustworthy persisted timeline existed, by reason
	// (absent, unreadable, mismatch, cached, no-path).
	TimelineRefusals = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "weft_ha_postgresql",
		Name:      "timeline_refusals_total",
		Help:      "Timeline announcements refused (timeline 0) for want of a trustworthy persisted timeline, by reason.",
	}, []string{"reason"})

	// LineageRefusals counts the promotions and streams refused by the lineage
	// tokens, by reason (fork, unproven, damaged, pending, blocked).
	LineageRefusals = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "weft_ha_postgresql",
		Name:      "lineage_refusals_total",
		Help:      "Promotions or streams refused by the lineage tokens, by reason.",
	}, []string{"reason"})

	// LineageRecords is the number of lineage records in the store; an alert is
	// raised above the configured threshold.
	LineageRecords = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "weft_ha_postgresql",
		Name:      "lineage_records",
		Help:      "Number of lineage records held in the store.",
	})
)

func init() {
	prometheus.MustRegister(NodeRole, FailoversTotal, SyncCommitOverrides, WALGateClosed, TimelineRefusals, LineageRefusals, LineageRecords)
}

// Server serves /metrics.
type Server struct {
	srv *http.Server
	log *slog.Logger
}

// New builds a metrics server bound to addr.
func New(addr string, log *slog.Logger) *Server {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	return &Server{
		srv: &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second},
		log: log,
	}
}

// Start binds the listener and serves in the background.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.srv.Addr)
	if err != nil {
		return err
	}
	go func() {
		if err := s.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.log.Error("metrics server stopped", "err", err)
		}
	}()
	return nil
}

// Shutdown gracefully stops the server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.srv.Shutdown(ctx)
}
