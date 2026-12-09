package metrics

import (
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

const (
	namespace = "search"

	indexerSubsystem = "indexer"
)

var (
	// ResourceSearchQueryTotal tracks the total number of search queries
	ResourceSearchQueryTotal = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      namespace,
			Name:           "query_total",
			Help:           "Total number of search queries",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"status"},
	)

	// ResourceSearchQueryDuration tracks the duration of search queries
	ResourceSearchQueryDuration = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace:      namespace,
			Name:           "query_duration_seconds",
			Help:           "Duration of search queries in seconds",
			StabilityLevel: metrics.ALPHA,
			Buckets:        metrics.ExponentialBuckets(0.001, 2, 14),
		},
		[]string{"operation"},
	)

	// IndexerPendingOperations tracks the number of operations buffered in the
	// indexer batcher but not yet handed to a flush.
	IndexerPendingOperations = metrics.NewGaugeVec(
		&metrics.GaugeOpts{
			Namespace:      namespace,
			Subsystem:      indexerSubsystem,
			Name:           "pending_operations",
			Help:           "Number of operations currently buffered in the indexer batcher",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"type"},
	)

	// IndexerInFlightFlushes tracks the number of flush goroutines currently
	// talking to Meilisearch. It is capped by --batch-max-inflight-flushes.
	IndexerInFlightFlushes = metrics.NewGauge(
		&metrics.GaugeOpts{
			Namespace:      namespace,
			Subsystem:      indexerSubsystem,
			Name:           "inflight_flushes",
			Help:           "Number of indexer flushes currently in flight",
			StabilityLevel: metrics.ALPHA,
		},
	)

	// IndexerConsumerStops counts JetStream consumers that stopped after
	// attaching, such as when the consumer is deleted or its stream recreated.
	IndexerConsumerStops = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      namespace,
			Subsystem:      indexerSubsystem,
			Name:           "consumer_stops_total",
			Help:           "Total number of indexer JetStream consumers that stopped after attaching",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"consumer"},
	)

	// IndexerFlushDuration tracks how long a flush takes, including the wait for
	// the Meilisearch tasks it enqueued.
	IndexerFlushDuration = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace:      namespace,
			Subsystem:      indexerSubsystem,
			Name:           "flush_duration_seconds",
			Help:           "Duration of indexer flushes in seconds",
			StabilityLevel: metrics.ALPHA,
			Buckets:        metrics.ExponentialBuckets(0.05, 2, 14),
		},
		[]string{"type"},
	)

	// IndexerFlushTotal tracks the outcome of indexer flushes.
	IndexerFlushTotal = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      namespace,
			Subsystem:      indexerSubsystem,
			Name:           "flush_total",
			Help:           "Total number of indexer flushes by type and outcome",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"type", "status"},
	)

	// IndexerFlushSlotWait tracks the time spent waiting for a free in-flight
	// flush slot. A non-zero value means the indexer is applying backpressure to
	// the JetStream consumer.
	IndexerFlushSlotWait = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace:      namespace,
			Subsystem:      indexerSubsystem,
			Name:           "flush_slot_wait_seconds",
			Help:           "Time spent waiting for a free in-flight flush slot in seconds",
			StabilityLevel: metrics.ALPHA,
			Buckets:        metrics.ExponentialBuckets(0.001, 2, 18),
		},
		[]string{"type"},
	)

	// IndexerAckProgress tracks InProgress heartbeats sent while a flush is
	// running, counted once per message per tick.
	IndexerAckProgress = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      namespace,
			Subsystem:      indexerSubsystem,
			Name:           "ack_progress_total",
			Help:           "Total number of JetStream InProgress heartbeats sent during indexer flushes",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"type"},
	)

	// IndexerMessagesNacked tracks messages returned to JetStream for redelivery
	// because their batch failed to flush.
	IndexerMessagesNacked = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      namespace,
			Subsystem:      indexerSubsystem,
			Name:           "messages_nacked_total",
			Help:           "Total number of NATS messages nacked after a failed indexer flush",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"type"},
	)

	// IndexerStaleWritesSuperseded counts operations the document state store
	// showed to be older than a state already recorded by an earlier flush,
	// possibly on another replica. The recorded state is applied instead.
	IndexerStaleWritesSuperseded = metrics.NewCounter(
		&metrics.CounterOpts{
			Namespace:      namespace,
			Subsystem:      indexerSubsystem,
			Name:           "stale_writes_superseded_total",
			Help:           "Total number of indexer operations replaced by a newer recorded state for the same document",
			StabilityLevel: metrics.ALPHA,
		},
	)

	// IndexerOrderRepairs counts documents a flush enqueued a second time
	// because a newer state had been enqueued before the flush's own task and
	// would otherwise have been overwritten by it.
	IndexerOrderRepairs = metrics.NewCounter(
		&metrics.CounterOpts{
			Namespace:      namespace,
			Subsystem:      indexerSubsystem,
			Name:           "order_repairs_total",
			Help:           "Total number of documents re-enqueued so their newest state lands after an older task",
			StabilityLevel: metrics.ALPHA,
		},
	)

	// IndexerDocStateBucketBytes tracks the size of the document state bucket.
	// A KV bucket refuses new writes once it reaches its byte limit, which
	// fails every flush, so this is the signal to grow the bucket before then.
	// It is refreshed by the readiness check.
	IndexerDocStateBucketBytes = metrics.NewGauge(
		&metrics.GaugeOpts{
			Namespace:      namespace,
			Subsystem:      indexerSubsystem,
			Name:           "doc_state_bucket_bytes",
			Help:           "Bytes stored in the indexer's document state KV bucket",
			StabilityLevel: metrics.ALPHA,
		},
	)
)

// init registers all custom metrics with the legacy registry
// This ensures they're included in the /metrics endpoint
func init() {
	legacyregistry.MustRegister(
		ResourceSearchQueryTotal,
		ResourceSearchQueryDuration,
		IndexerPendingOperations,
		IndexerInFlightFlushes,
		IndexerConsumerStops,
		IndexerFlushDuration,
		IndexerFlushTotal,
		IndexerFlushSlotWait,
		IndexerAckProgress,
		IndexerMessagesNacked,
		IndexerStaleWritesSuperseded,
		IndexerOrderRepairs,
		IndexerDocStateBucketBytes,
	)
}
