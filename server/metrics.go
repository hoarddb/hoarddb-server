// Package server — Prometheus metrics for hoardDB.
//
// Provides request-level, ring-operation and node-level metrics exposed via a /metrics
// HTTP endpoint. All metrics are registered once at init time and updated
// by the InstrumentHandler wrapper on the request path, or by the hook the
// ring node reports through.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	_ "net/http/pprof"
	"runtime"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// requestFaultsRecoveredHelp is the help text both series of
// hoarddb_request_faults_recovered_total share, as the registry requires.
const requestFaultsRecoveredHelp = "Request handler faults the server recovered from, by port (driver or internode): the request failed, its connection was closed and the process kept serving. Any non-zero value is a server bug; the error-level log line names the fault id and carries the stack."

// Prometheus metric descriptors, registered once at init.
var (
	requestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hoarddb_requests_total",
			Help: "Total requests by opcode and status.",
		},
		[]string{"method", "status"},
	)

	requestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "hoarddb_request_duration_seconds",
			Help:    "Request duration in seconds by opcode.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method"},
	)

	requestInFlight = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "hoarddb_request_in_flight",
			Help: "Number of requests currently being processed.",
		},
	)

	// ringOperationsTotal counts the ring operations this node admits, by the verb of the
	// operation's class. One hook sits at the single choke point every ring path passes through
	// (admitIn), so a keyed request, each operation of a batch and each key of a get-many are
	// counted once, and a refused operation is counted too. 18 verbs, never 46: the admin,
	// membership and user classes never reach that hook. One series per verb, never one per
	// bucket, database, entity, slot or peer.
	ringOperationsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hoarddb_ring_operations_total",
			Help: "Ring operations this node admitted, by verb: a lone keyed request, each operation of a RING_BATCH and each key of a RING_GET_MANY, counted whether it was then answered or refused. An operation a frame's deadline skipped before admission is not counted.",
		},
		[]string{"verb"},
	)

	// ringRefusalsTotal counts the refusals a ring node answers, by the code the client is
	// told: a lone frame's OpError, one refused operation inside a RING_REPLY (a batch's frame
	// stays ok, so the frame is the wrong place to count) and UNAVAILABLE for a reply that
	// could not be encoded. The code set is cluster.Code, closed; the refusal path is
	// exceptional, so it labels directly instead of pre-resolving a table. One series per code,
	// never one per bucket, database, entity, slot or peer.
	ringRefusalsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hoarddb_ring_refusals_total",
			Help: "Ring refusals this node answered, by the code the client was told: a lone keyed request's error frame, one refused operation inside a RING_BATCH or RING_GET_MANY reply, or UNAVAILABLE for a reply that could not be encoded.",
		},
		[]string{"code"},
	)

	// guardTotal counts guarded updates and deletes by outcome: applied when the guard held,
	// refused when it did not. A deduped retry is not counted again. One series each, never
	// one per bucket.
	guardTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hoarddb_update_guard_total",
			Help: "Guarded updates and deletes by outcome: applied when the if guard held, refused when it did not.",
		},
		[]string{"outcome"},
	)

	// pipelineDrainsTotal and pipelineDrainWaitSeconds count the owner writes that waited for a
	// pair's pending list to drain, and the seconds they waited: an epoch opener, a catalog write,
	// a retry behind its own original, and a write to a document with a pending write that was
	// not admitted on the pending state (a refusal, a guard that did not hold) or could not be
	// judged on it. A same-document write that is admitted on the pending state joins the group
	// commit and is not counted. Two node-wide series: no label, nothing per bucket, store or
	// document, and O(1) work per wait at any bucket count.
	pipelineDrainsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_write_pipeline_drains_total",
		Help: "Owner writes that waited for a pair's pending writes to drain before they could be appended.",
	})
	pipelineDrainWaitSeconds = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_write_pipeline_drain_wait_seconds_total",
		Help: "Seconds the writes counted by hoarddb_write_pipeline_drains_total spent waiting.",
	})

	// The buffered-durability series (buffered-durability spec 3.6): node-wide, no label, nothing per
	// database or bucket, O(1) work per event. flushes counts the flusher's fsyncs, flush failures every
	// failed flush it, a barrier or a stop reported, capped the writes that waited for their own fsync
	// because the oldest acknowledged-unsynced write was a second old, and barrier fsyncs the barriers
	// (store marker, memtable flush, position answer, seed cut) that had to fsync. The gauge is the age
	// of the oldest write acknowledged and not yet on disk, 0 when none.
	bufferedFlushesTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_ring_wal_buffered_flushes_total",
		Help: "Log fsyncs made by this node's buffered-durability flusher.",
	})
	bufferedFlushFailuresTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_ring_wal_buffered_flush_failures_total",
		Help: "Failed log fsyncs this node's buffered-durability window was told of.",
	})
	bufferedCappedWritesTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_ring_wal_buffered_capped_writes_total",
		Help: "Writes to buffered databases that waited for their own fsync because the oldest unsynced acknowledged write was older than one second.",
	})
	bufferedBarrierFsyncsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_ring_wal_buffered_barrier_fsyncs_total",
		Help: "Barriers (store sync marker, memtable flush, position answer, seed cut) that had to fsync the log.",
	})
	bufferedUnsyncedSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hoarddb_ring_wal_buffered_unsynced_seconds",
		Help: "Age in seconds of the oldest write acknowledged to a buffered database and not yet fsynced; 0 when none.",
	})

	// storeManyOpsTotal and storeManyElementsTotal count the push many and put many writes this
	// node applied as owner, and their elements, so an operator sees that a loader uses the many
	// verbs and how full its operations are. Labelled by verb only: two series each,
	// nothing per bucket, store or document.
	storeManyOpsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hoarddb_ring_store_many_ops_total",
		Help: "Push many and put many writes this node applied as owner, by verb.",
	}, []string{"verb"})
	storeManyElementsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hoarddb_ring_store_many_elements_total",
		Help: "Elements the writes counted by hoarddb_ring_store_many_ops_total carried, by verb.",
	}, []string{"verb"})

	// The user store's version, which a cluster member's table follower advances and a node
	// without a cluster advances on every change. It is one node-wide gauge: a series per bucket
	// is cardinality that 10^6 buckets cannot afford.
	authConfigVersion = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hoarddb_auth_config_version",
		Help: "This node's user store version.",
	})

	// Failed applies (shared-storage spec §4.4 rule 5, §11 Q23 and Q24). Both
	// are node-wide: a series per bucket is cardinality that 10^6 buckets
	// cannot afford, and the log line names the bucket.
	applyFailuresOwed = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hoarddb_apply_failures_owed",
		Help: "Writes whose store apply failed on this node and which replay still owes; each holds WAL retention until the next restart.",
	})
	// replicaDivergences counts entries this node refused although their
	// owner applied them (replication dispatch 10, R8-E). One node-wide
	// series; the bucket and the sender are in the ERROR and the 'v' record.
	replicaDivergences = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_replica_divergences_total",
		Help: "Entries this replica refused although their owner applied them; each stops replication from that owner to this node until 'migrate' repairs the bucket.",
	})
	indexUniqueRefusals = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_index_unique_refusals_total",
		Help: "Writes refused because a unique index already held the value, whether the owner's pre-check or the apply caught them.",
	})
	// indexesByState counts this node's declared indexes by state, a closed
	// set of four values: ready, building, conflicted, unreadable. Per-index
	// detail is describe's, on demand.
	indexesByState = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hoarddb_indexes",
		Help: "Declared secondary indexes on this node, by state. A conflicted or unreadable index refuses search; describe names it.",
	}, []string{"state"})
	ttlSweepDocuments = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hoarddb_ttl_sweep_documents_total",
		Help: "Documents the TTL sweeper expired (deleted), found refreshed since its scan (spared), failed to expire (failed), or left whole because their store fields are too large to delete in one step (skipped; counted again each pass that retries them).",
	}, []string{"outcome"})
	ttlSweepDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "hoarddb_ttl_sweep_duration_seconds",
		Help:    "How long each TTL sweep pass took.",
		Buckets: prometheus.DefBuckets,
	})
	ttlSweepBudgetExhausted = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_ttl_sweep_budget_exhausted_total",
		Help: "TTL sweep passes that ended on their budget with expired documents left; each starts the next pass at once.",
	})
	ttlBacklogEstimate = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hoarddb_ttl_backlog_estimate",
		Help: "Expired documents the last TTL pass found and did not reach, summed over every TTL bucket: a lower bound, 0 when it drained.",
	})
	indexOrphanSkips = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_index_orphan_skips_total",
		Help: "Index entries search skipped because the document they name does not exist; never repaired on the read path.",
	})
	// The two typed-field counters (typed-fields spec §9.5) are node-wide and
	// unlabelled: each counts once per write, on the apply that answers the
	// client, never on a replica or in replay (answersClient). The hourly warn
	// line names the buckets.
	fieldTypeRefusals = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_field_type_refusals_total",
		Help: "Writes refused because a value did not match its bucket's declared field types (field_types: strict).",
	})
	fieldTypeMismatchesAccepted = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_field_type_mismatches_accepted_total",
		Help: "Writes stored although a value did not match its bucket's declared field types (field_types: warn); the hourly log line names the buckets.",
	})
	replicaConstraintDisagreements = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_replica_constraint_disagreements_total",
		Help: "Writes a replica and its owner answered differently under a unique index, the bucket's declared field types or a path rule; each leaves the replica's copy of its bucket different from the owner's.",
	})
	applyFailuresNotReplayed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_apply_failures_not_replayed_total",
		Help: "Failed writes replay could not apply without diverging from the replicas; each leaves this node's copy of its bucket different from theirs.",
	})

	// The reclaimer (shared-storage spec §5.2.8 answer 2): aggregates only,
	// with no label. A series per dropped bucket is cardinality a million
	// buckets cannot afford; one bucket's progress is its reclaim record's
	// keys_deleted and files_unlinked. The two gauges are set by each lap from
	// what it walked, never by a scan at start.
	reclaimPendingRecords = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hoarddb_reclaim_pending_records",
		Help: "Reclaim records of dropped buckets whose space is still being reclaimed, as of the reclaimer's last lap.",
	})
	reclaimKeysDeleted = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_reclaim_keys_deleted_total",
		Help: "Keys of dropped buckets the reclaimer has deleted.",
	})
	reclaimKeysVisited = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_reclaim_keys_visited_total",
		Help: "Stored versions the reclaimer has walked, delete markers included: the unit its budget is charged in.",
	})
	reclaimFilesUnlinked = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_reclaim_files_unlinked_total",
		Help: "Blob payload files of dropped buckets the reclaimer has unlinked.",
	})
	reclaimOldestPendingSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hoarddb_reclaim_oldest_pending_seconds",
		Help: "Age of the oldest pending reclaim record, as of the reclaimer's last lap; 0 when none is pending. Past a day the server warns.",
	})

	// The frame-length guard's counter (query-pipelining spec §3.3). The count
	// lives in transport, which cannot import this package, so the metric
	// reads it rather than being incremented.
	responseFrameTooLarge = prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "hoarddb_response_frame_too_large_total",
		Help: "Responses replaced by RESULT_TOO_LARGE because they exceeded the 32 MiB frame limit; any non-zero value is a server bug.",
	}, func() float64 { return float64(transport.OversizedResponses()) })

	// Request handler faults recovered at the request boundary, one series
	// per port and none per bucket or opcode: the log line carries the
	// opcode, the fault id and the stack. The counts live in transport.
	requestFaultsRecoveredDriver = prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name:        "hoarddb_request_faults_recovered_total",
		Help:        requestFaultsRecoveredHelp,
		ConstLabels: prometheus.Labels{"port": "driver"},
	}, func() float64 {
		driver, _ := transport.RecoveredFaults()
		return float64(driver)
	})
	requestFaultsRecoveredInternode = prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name:        "hoarddb_request_faults_recovered_total",
		Help:        requestFaultsRecoveredHelp,
		ConstLabels: prometheus.Labels{"port": "internode"},
	}, func() float64 {
		_, internode := transport.RecoveredFaults()
		return float64(internode)
	})

	// Reads that reached a damaged block of the node store. The
	// count lives in storage, which logs the first; one node-wide series,
	// because which bucket a read was for is in the read's error, not a label.
	storeDamagedReads = prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "hoarddb_store_damaged_reads_total",
		Help: "Reads, by key or by walk, that reached a block of the node store that failed its checksum or could not be read; any non-zero value means a store file is damaged and the node needs restoring from a replica or a backup.",
	}, func() float64 { return float64(storage.DamagedReads()) })

	// Queries refused by their result budget (query-pipelining spec §3.2). The
	// method label takes the five query names, passed as constants rather
	// than Opcode.String(), which names one of them UNKNOWN.
	queryResultTooLarge = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hoarddb_query_result_too_large_total",
		Help: "Queries refused with RESULT_TOO_LARGE because what they had to hold outgrew HOARDDB_QUERY_MAX_RESULT_BYTES.",
	}, []string{"method"})

	// The delivery counters of claim, ack, release, extend and the return step
	// (claim-ack-spec 11.1). Node aggregates, never labelled by database or
	// bucket (TestNoDeliveryMetricHasABucketLabel): the paced log line and the
	// bucket's own answers name the bucket. Counted once, on the apply that
	// answers the client (answeringApply).
	queueClaims = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_queue_claims_total",
		Help: "Claims this node answered, empty ones included.",
	})
	queueClaimedEntries = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_queue_claimed_entries_total",
		Help: "Entries claims moved under a lease.",
	})
	queueLeaseSettlements = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hoarddb_queue_lease_settlements_total",
		Help: "Ack, release and extend answers, by verb and by the state of the lease they named.",
	}, []string{"verb", "lease_state"})
	queueEntriesReturned = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_queue_entries_returned_total",
		Help: "Entries written back to their queue because their lease ended or was released.",
	})
	queueEntriesDeadLettered = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hoarddb_queue_entries_dead_lettered_total",
		Help: "Entries moved to a dead list, by reason: max_deliveries (claimed too many times) or collided (a heap id was pushed again while it was claimed).",
	}, []string{"reason"})
	queueLeaseClockSteps = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_queue_lease_clock_steps_total",
		Help: "Applies whose stamped time fell behind a bucket's lease clock by more than the tolerance, so the stamp won; a node clock that steps back this far is worth finding.",
	})
	queueDeadRequeued = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_queue_dead_requeued_total",
		Help: "Dead entries written back to their queue by a requeue.",
	})
	queueDeadDiscarded = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_queue_dead_discarded_total",
		Help: "Dead entries dropped by a discard.",
	})
	queueClaimsEntryTooLarge = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_queue_claims_entry_too_large_total",
		Help: "Claims refused because the entry at the front of the queue is too large to claim; pop takes such an entry.",
	})
	queueEmptyClaimsUnlogged = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_queue_empty_claims_unlogged_total",
		Help: "Claims the bucket's owner answered empty without logging them: nothing to take and no lease to return.",
	})

	// Query admission (query-pipelining spec §3.1, §3.1.1). Node aggregates:
	// the two pools' held slots, and one wait histogram labelled by pool
	// (build doc SA-11).
	queryExecuteInFlight = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hoarddb_query_in_flight",
		Help: "Queries holding an execution slot: executing, or waiting for their answer's write.",
	})
	queryForwardInFlight = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "hoarddb_query_forwarded_in_flight",
		Help: "Forwarded query results this node holds for its clients, each under a forwarded-result slot.",
	})
	queryAdmissionWait = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "hoarddb_query_admission_wait_seconds",
		Help:    "How long a query waited for a slot, by pool: execute (running it) or forward (holding its forwarded result).",
		Buckets: prometheus.DefBuckets,
	}, []string{"pool"})
	// Queries abandoned because their client went away (query-pipelining
	// spec §3.4): one node-wide series.
	queryCancelled = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "hoarddb_query_cancelled_total",
		Help: "Queries stopped, while waiting for a slot or while walking, because the connection that asked for them was gone.",
	})

	// Internode requests in flight (query-pipelining spec §3.6, build doc
	// step 8), labelled by peer node ID and lane: O(peers) series, never
	// per bucket. A peer's series are removed when the peer is closed.
	internodeInFlight = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hoarddb_internode_in_flight",
		Help: "Requests this node has in flight to a peer, by lane: control (replication, membership) or request (forwarded client traffic, migration).",
	}, []string{"peer", "lane"})
)

// ringOperationByClass holds one counter per class admitIn admits, resolved once at init by
// ringOperationCounters, so the request path is an array index and an Inc and the label set is
// fixed for the process's life. A class the handler never admits has no counter here and is
// not counted, which is what keeps the verb label at 18 values.
var ringOperationByClass = ringOperationCounters()

// ringOperationCounters pre-resolves the counter of every admitted verb class.
func ringOperationCounters() [256]prometheus.Counter {
	var counters [256]prometheus.Counter
	for _, class := range wire.RingOperationsClasses() {
		if name := wire.RingClassName(class); name != "" {
			counters[class] = ringOperationsTotal.WithLabelValues(name)
		}
	}
	return counters
}

func init() {
	prometheus.MustRegister(
		requestsTotal,
		requestDuration,
		requestInFlight,
		ringOperationsTotal,
		ringRefusalsTotal,
		guardTotal,
		pipelineDrainsTotal,
		storeManyOpsTotal,
		storeManyElementsTotal,
		pipelineDrainWaitSeconds,
		bufferedFlushesTotal,
		bufferedFlushFailuresTotal,
		bufferedCappedWritesTotal,
		bufferedBarrierFsyncsTotal,
		bufferedUnsyncedSeconds,
		authConfigVersion,
		applyFailuresOwed,
		applyFailuresNotReplayed,
		replicaConstraintDisagreements,
		fieldTypeRefusals,
		fieldTypeMismatchesAccepted,
		indexOrphanSkips,
		indexUniqueRefusals,
		replicaDivergences,
		indexesByState,
		ttlSweepDocuments,
		ttlSweepDuration,
		ttlSweepBudgetExhausted,
		ttlBacklogEstimate,
		reclaimPendingRecords,
		reclaimKeysDeleted,
		reclaimKeysVisited,
		reclaimFilesUnlinked,
		reclaimOldestPendingSeconds,
		responseFrameTooLarge,
		requestFaultsRecoveredDriver,
		requestFaultsRecoveredInternode,
		storeDamagedReads,
		queryResultTooLarge,
		queueClaims,
		queueClaimedEntries,
		queueLeaseSettlements,
		queueEntriesReturned,
		queueEntriesDeadLettered,
		queueLeaseClockSteps,
		queueClaimsEntryTooLarge,
		queueEmptyClaimsUnlogged,
		queueDeadRequeued,
		queueDeadDiscarded,
		queryExecuteInFlight,
		queryForwardInFlight,
		queryAdmissionWait,
		queryCancelled,
		internodeInFlight,
		batchRequestsTotal,
		batchItemsTotal,
		batchItemsPerRequest,
		batchForwardsTotal,
		batchItemsInFlight,
		batchAnswersTrimmed,
	)
}

// InstrumentHandler wraps a transport.RequestHandler so every request frame
// is recorded in Prometheus.
//
// This replaces the previous gRPC unary interceptor: the TCP transport has no
// middleware chain, so instrumentation lives on the request-handler wrapper
// that listen.go installs around NewHandler.
func InstrumentHandler(next transport.RequestHandler) transport.RequestHandler {
	return func(ctx context.Context, frame *transport.Frame) (*transport.Frame, error) {
		op := frame.Opcode.String()

		requestInFlight.Inc()
		start := time.Now()

		resp, err := next(ctx, frame)

		duration := time.Since(start).Seconds()
		requestInFlight.Dec()

		statusStr := "ok"
		if err != nil || (resp != nil && resp.Opcode == transport.OpError) {
			statusStr = "error"
		}

		requestsTotal.WithLabelValues(op, statusStr).Inc()
		requestDuration.WithLabelValues(op).Observe(duration)

		return resp, err
	}
}

// writeProbeResponse sets the status and body for a /health or /ready probe.
// A failed Write means the client already dropped the connection; there is
// no retry that helps, so this only logs rather than propagating an error a
// http.HandlerFunc has no return path for.
func writeProbeResponse(w http.ResponseWriter, status int, body string) {
	w.WriteHeader(status)
	if _, err := w.Write([]byte(body)); err != nil {
		slog.Default().Warn("writing probe response", "error", err)
	}
}

// probeBody is the JSON /health answers with: the verdict, who gave it, and
// the reasons when the verdict is no.
type probeBody struct {
	Healthy bool     `json:"healthy"`
	NodeID  string   `json:"node_id,omitempty"`
	Uptime  string   `json:"uptime,omitempty"`
	Reasons []string `json:"reasons,omitempty"`
}

// writeHealthProbe answers /health: 200 when the body says healthy, 503
// otherwise.
func writeHealthProbe(w http.ResponseWriter, body probeBody) {
	encoded, err := json.Marshal(body)
	if err != nil {
		slog.Default().Warn("encoding the health probe answer", "error", err)
		writeProbeResponse(w, http.StatusInternalServerError, "could not encode the health answer")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	status := http.StatusOK
	if !body.Healthy {
		status = http.StatusServiceUnavailable
	}
	writeProbeResponse(w, status, string(encoded))
}

// newMetricsMux builds the routes served by the metrics HTTP server:
// Prometheus scraping at /metrics plus the /live, /health and /ready probes. It is
// factored out of StartMetricsServer so tests can exercise the real mux
// instead of reimplementing the handlers in closures.
func newMetricsMux(server *Server) *http.ServeMux {
	mux := http.NewServeMux()
	// promhttp.Handler() with the gatherer swapped: plain HandlerFor would drop
	// promhttp_metric_handler_requests_total and _in_flight.
	// InstrumentMetricHandler reuses those counters when they are already
	// registered, so building several muxes in one process is safe.
	mux.Handle("/metrics", promhttp.InstrumentMetricHandler(prometheus.DefaultRegisterer,
		promhttp.HandlerFor(metricsGatherer(server), promhttp.HandlerOpts{})))
	mux.HandleFunc("/live", func(w http.ResponseWriter, r *http.Request) {
		// Liveness is "the process answers", nothing more: a node short of
		// disk or with a damaged store is not mended by a restart.
		writeProbeResponse(w, http.StatusOK, "alive")
	})
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if server == nil {
			writeHealthProbe(w, probeBody{Reasons: []string{"server not initialized"}})
			return
		}
		check, err := server.HealthCheck()
		if err != nil {
			writeHealthProbe(w, probeBody{Reasons: []string{"health check failed: " + err.Error()}})
			return
		}
		writeHealthProbe(w, probeBody{Healthy: check.Healthy, NodeID: check.NodeID, Uptime: check.Uptime, Reasons: check.Reasons})
	})
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		if server == nil {
			writeProbeResponse(w, http.StatusServiceUnavailable, "server not initialized")
			return
		}
		if server.auth == nil {
			writeProbeResponse(w, http.StatusServiceUnavailable, "auth not initialized")
			return
		}
		// Ready follows the same verdict as /health, so a probe that watches
		// only readiness stops sending traffic to a node that cannot serve it.
		check, err := server.HealthCheck()
		if err != nil {
			writeProbeResponse(w, http.StatusServiceUnavailable, "health check failed: "+err.Error())
			return
		}
		if !check.Healthy {
			writeProbeResponse(w, http.StatusServiceUnavailable, "not ready: "+strings.Join(check.Reasons, "; "))
			return
		}
		writeProbeResponse(w, http.StatusOK, "ready")
	})
	return mux
}

// metricsGatherer is what /metrics serves: the default registry and, beside
// it, the server's own registries (capacity_metrics.go, the seeding counters,
// the document cache), which are per Server so that in-process servers keep
// separate series. A nil server gets the default registry alone; a bare one
// whose sampler never started has no capacity registry.
func metricsGatherer(server *Server) prometheus.Gatherer {
	gatherers := prometheus.Gatherers{prometheus.DefaultGatherer}
	if server == nil {
		return gatherers
	}
	if server.capacity != nil {
		gatherers = append(gatherers, server.capacity.metrics.registry)
	}
	if server.seedMetrics != nil {
		gatherers = append(gatherers, server.seedMetrics)
	}
	if server.documentCacheMetrics != nil {
		gatherers = append(gatherers, server.documentCacheMetrics)
	}
	return gatherers
}

// The runtime setters, variables so a test can see what applyPProfSampling asks for.
var (
	setBlockProfileRate     = runtime.SetBlockProfileRate
	setMutexProfileFraction = runtime.SetMutexProfileFraction
)

// applyPProfSampling turns on block and mutex sampling when pprof is enabled. Without it the
// block and mutex profiles the endpoint serves are empty, which hides lock and wait costs.
// A node that did not ask for pprof keeps the runtime's default of no sampling.
func applyPProfSampling(cfg *config.Config) {
	if !cfg.Debug.PProfEnabled {
		return
	}
	setBlockProfileRate(cfg.Debug.PProfBlockRateNS)
	setMutexProfileFraction(cfg.Debug.PProfMutexFraction)
}

// pprofListen is where the pprof debug server binds when debug.pprof_enabled
// is set. A variable so a test can bind an ephemeral loopback port.
var pprofListen = "127.0.0.1:6060"

// StartMetricsServer starts an HTTP server that exposes Prometheus metrics
// on the /metrics endpoint. It is non-blocking and returns immediately.
// The server is only started if cfg.Metrics.Enabled is true; the pprof debug
// server is started when cfg.Debug.PProfEnabled is, independently. The
// listener is bound before the start returns, so a taken port is an error the
// caller sees rather than a log line about a listener that is not there.
func StartMetricsServer(cfg *config.Config, logger *slog.Logger, server *Server) error {
	// pprof has its own switch and must not depend on metrics being on: with
	// metrics off it used to be skipped by the early return
	// below, with no log line and no error. Nor may metrics depend
	// on pprof: a pprof bind failure is reported, and metrics still start.
	var pprofErr error
	if cfg.Debug.PProfEnabled {
		applyPProfSampling(cfg)
		pprofErr = startPProfServer(logger)
	}
	if !cfg.Metrics.Enabled {
		logger.Info("metrics server disabled")
		return pprofErr
	}

	listen := cfg.Metrics.Listen
	if listen == "" {
		// One default, in config.DefaultConfig. A second one here silently
		// overrode a metrics.listen the server never saw, and hid a typo.
		return fmt.Errorf("metrics are enabled but metrics.listen is empty: set HOARDDB_METRICS_LISTEN=127.0.0.1:9433, or turn the endpoint off with HOARDDB_METRICS_ENABLED=false")
	}

	mux := newMetricsMux(server)

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	listener, err := net.Listen("tcp", listen)
	if err != nil {
		return fmt.Errorf("cannot listen on %s (metrics.listen): %w. Change the address with HOARDDB_METRICS_LISTEN (for example HOARDDB_METRICS_LISTEN=127.0.0.1:9434), or turn the endpoint off with HOARDDB_METRICS_ENABLED=false", listen, err)
	}
	logger.Info("metrics HTTP server listening", "address", listener.Addr().String())
	go func() {
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics HTTP server error", "error", err)
		}
	}()

	return pprofErr
}

// startPProfServer binds the pprof debug server and serves it in the
// background. The listener is bound before the log line, so the address
// logged is the one serving and a bind failure is an error, not a line.
func startPProfServer(logger *slog.Logger) error {
	listener, err := net.Listen("tcp", pprofListen)
	if err != nil {
		return fmt.Errorf("starting the pprof debug server on %s: %w", pprofListen, err)
	}
	pprofServer := &http.Server{ReadHeaderTimeout: 5 * time.Second}
	logger.Info("pprof debug server listening", "address", listener.Addr().String())
	go func() {
		if err := pprofServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("pprof debug server error", "error", err)
		}
	}()
	return nil
}

// observeRingClass counts one ring operation by its class's verb: the hook the node calls
// from admitIn, once per keyed, batch and get-many operation.
func observeRingClass(class wire.RingClass) {
	if counter := ringOperationByClass[class]; counter != nil {
		counter.Inc()
	}
}

// observeRingRefusal counts one ring refusal by the code the client was told.
func observeRingRefusal(code cluster.Code) {
	ringRefusalsTotal.WithLabelValues(code.String()).Inc()
}

// observeDrain counts one write's wait for a pair's pending list to drain.
func observeDrain(waited time.Duration) {
	pipelineDrainsTotal.Inc()
	pipelineDrainWaitSeconds.Add(waited.Seconds())
}

// observeStoreMany counts one push many or put many the ring node applied as owner.
func observeStoreMany(verb byte, elements int) {
	label := "push_many"
	if verb == cluster.VerbPutMany {
		label = "put_many"
	}
	storeManyOpsTotal.WithLabelValues(label).Inc()
	storeManyElementsTotal.WithLabelValues(label).Add(float64(elements))
}

// observeGuard counts one guarded write the ring node ordered.
func observeGuard(applied bool) {
	outcome := "refused"
	if applied {
		outcome = "applied"
	}
	guardTotal.WithLabelValues(outcome).Inc()
}
