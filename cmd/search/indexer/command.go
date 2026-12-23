package indexer

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"go.miloapis.net/search/internal/indexer"
	searchv1alpha1 "go.miloapis.net/search/pkg/apis/search/v1alpha1"
	"go.miloapis.net/search/pkg/meilisearch"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/component-base/metrics/legacyregistry"
	"k8s.io/klog/v2"
	runtimecache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
)

// consumerAckWait mirrors the ackWait configured on the JetStream consumers in
// config/components/nats-config/nats-consumer.yaml. It is not exposed to this
// process, so it is duplicated here to bound the indexing timeouts.
const consumerAckWait = 300 * time.Second

// docStateMaxBytesDefault is the byte limit the document state bucket is
// created with. A KV bucket discards new writes once it is full, which fails
// every flush, so the limit is generous: a record holds a copy of its
// document, and there is one per indexed document per index.
const docStateMaxBytesDefault int64 = 10 << 30

// docStateTTLDefault mirrors the audit stream's maxAge in
// config/components/nats-streams/nats-streams.yaml. A record must outlive
// every event that could still be redelivered for its document, or a late
// event could be applied with nothing left to order it against.
const docStateTTLDefault = 7 * 24 * time.Hour

const (
	// heartbeatMargin is how many heartbeat intervals an ackWait must fit. The
	// spare intervals absorb a lost or delayed tick without JetStream giving up on
	// a message that is still being indexed.
	heartbeatMargin = 3
	// heartbeatHardFloor is the point below which a single delayed tick already
	// redelivers messages, so falling under it is an error rather than a warning.
	heartbeatHardFloor = 2
)

// indexesPerFlushBudget is the assumed maximum number of index policies a
// single message can fan out to during one flush. Each in-flight flush issues
// one upload per index, so the upload semaphore must be able to accommodate
// every in-flight flush's per-index uploads at once, or flushes stall holding
// their flush slots while waiting on the upload semaphore and memory stays
// pinned. Taken from the production profile (see indexer.DefaultMaxInFlightFlushes).
const indexesPerFlushBudget = 10

// batchMaxConcurrentUploadsDefault sits above the floor the upload semaphore has
// to clear, indexer.DefaultMaxInFlightFlushes * indexesPerFlushBudget
// (16 * 10 = 160), leaving headroom for a policy count that grows past the
// profiled fan-out before the invariant in Validate trips.
const batchMaxConcurrentUploadsDefault = 200

// ResourceIndexerOptions holds the configuration for the resource indexer.
type ResourceIndexerOptions struct {
	// NATS connection and consumer settings
	NatsURL               string
	NatsAuditConsumerName string
	NatsStreamName        string
	NatsTLSCA             string
	NatsTLSCert           string
	NatsTLSKey            string

	// NATS re-index consumer settings (separate REINDEX_EVENTS stream)
	NatsReindexStream       string
	NatsReindexConsumerName string

	// Document state bucket, shared by every replica so that writes to one
	// document stay in resourceVersion order whichever replica flushes last.
	NatsDocStateBucket       string
	NatsDocStateReplicas     int
	NatsDocStateMaxBytes     int64
	NatsDocStateManageBucket bool
	NatsDocStateTimeout      time.Duration
	DocStateTTL              time.Duration

	// Meilisearch connection and timeout settings
	MeilisearchTaskWaitTimeout  time.Duration
	MeilisearchTaskPollInterval time.Duration
	MeilisearchHTTPTimeout      time.Duration
	BatchFlushTimeout           time.Duration
	MeilisearchDomain           string
	MeilisearchChunkSize        int
	MeilisearchMaxRetries       int
	MeilisearchRetryDelay       time.Duration

	// Batching and throughput tuning
	BatchSize                 int
	FlushInterval             time.Duration
	BatchMaxConcurrentUploads int
	BatchMaxInFlightFlushes   int
	BatchAckProgressInterval  time.Duration

	// Observability
	MetricsBindAddress     string
	HealthProbeBindAddress string
	LivenessStallThreshold time.Duration
	ConsumerDetachGrace    time.Duration

	// Multi-tenancy settings.
	EnableMultiTenancy bool
}

// NewResourceIndexerOptions creates a new ResourceIndexerOptions with default values.
func NewResourceIndexerOptions() *ResourceIndexerOptions {
	return &ResourceIndexerOptions{
		NatsURL:                     "nats://nats.nats-system.svc.cluster.local:4222",
		NatsAuditConsumerName:       "search-indexer",
		NatsStreamName:              "AUDIT_EVENTS",
		NatsReindexStream:           "REINDEX_EVENTS",
		NatsReindexConsumerName:     "search-reindexer",
		NatsDocStateBucket:          "SEARCH_INDEXER_DOC_STATE",
		NatsDocStateReplicas:        3,
		NatsDocStateMaxBytes:        docStateMaxBytesDefault,
		NatsDocStateManageBucket:    true,
		NatsDocStateTimeout:         5 * time.Second,
		DocStateTTL:                 docStateTTLDefault,
		MeilisearchTaskWaitTimeout:  10 * time.Minute,
		MeilisearchTaskPollInterval: 500 * time.Millisecond,
		MeilisearchHTTPTimeout:      60 * time.Second,
		BatchFlushTimeout:           indexer.DefaultFlushTimeout,
		MeilisearchDomain:           "http://meilisearch.meilisearch-system.svc.cluster.local:7700",
		MeilisearchChunkSize:        1000,
		BatchSize:                   1000,
		FlushInterval:               10 * time.Second,
		MeilisearchMaxRetries:       3,
		MeilisearchRetryDelay:       500 * time.Millisecond,
		BatchMaxConcurrentUploads:   batchMaxConcurrentUploadsDefault,
		BatchMaxInFlightFlushes:     indexer.DefaultMaxInFlightFlushes,
		BatchAckProgressInterval:    indexer.DefaultAckProgressInterval,
		MetricsBindAddress:          ":8080",
		HealthProbeBindAddress:      ":8081",
		LivenessStallThreshold:      30 * time.Minute,
		ConsumerDetachGrace:         5 * time.Minute,
		EnableMultiTenancy:          false,
	}
}

// AddFlags adds the flags for the resource indexer to the command.
func (o *ResourceIndexerOptions) AddFlags(fs *pflag.FlagSet) {
	fs.StringVar(&o.NatsURL, "nats-url", o.NatsURL, "The URL of the NATS server.")
	fs.StringVar(&o.NatsAuditConsumerName, "nats-audit-consumer-name", o.NatsAuditConsumerName, "The name of the audit-events JetStream consumer (must match the manifest).")
	fs.StringVar(&o.NatsStreamName, "nats-stream-name", o.NatsStreamName, "The name of the audit-events JetStream stream.")

	fs.StringVar(&o.NatsReindexStream, "nats-reindex-stream", o.NatsReindexStream, "The JetStream stream name for re-index messages.")
	fs.StringVar(&o.NatsReindexConsumerName, "nats-reindex-consumer-name", o.NatsReindexConsumerName, "The name of the re-index JetStream consumer (must match the manifest).")
	fs.StringVar(&o.NatsDocStateBucket, "nats-doc-state-bucket", o.NatsDocStateBucket, "The JetStream KV bucket that records the newest indexed state of every document. It is created if missing and must be shared by all replicas.")
	fs.IntVar(&o.NatsDocStateReplicas, "nats-doc-state-replicas", o.NatsDocStateReplicas, "The number of JetStream replicas for the document state bucket. Every flush claims through the bucket, so with one replica a single NATS server restart stops indexing on every replica. Set it to 1 only against a single-node NATS, such as a dev or kind cluster, which cannot place more replicas than it has servers.")
	fs.Int64Var(&o.NatsDocStateMaxBytes, "nats-doc-state-max-bytes", o.NatsDocStateMaxBytes, "The byte limit of the document state bucket. A full KV bucket discards new writes, which fails every flush and nacks its batch, so indexing stops until the bucket is grown: size it generously and alert on search_indexer_doc_state_bucket_bytes.")
	fs.BoolVar(&o.NatsDocStateManageBucket, "nats-doc-state-manage-bucket", o.NatsDocStateManageBucket, "Whether to apply the configured replicas, TTL, byte limit, history and storage to an existing document state bucket. Only those five settings are ever changed; the bucket's other settings are kept. When false, an existing bucket is used as it is and differences are only logged; a missing bucket is created either way.")
	fs.DurationVar(&o.NatsDocStateTimeout, "nats-doc-state-timeout", o.NatsDocStateTimeout, "How long one request to the document state bucket may take before it fails. A failed request nacks its batch for redelivery, and the readiness check on the bucket uses the same limit, so the readinessProbe timeoutSeconds must exceed it or the kubelet gives up before the check can report why.")
	fs.DurationVar(&o.DocStateTTL, "doc-state-ttl", o.DocStateTTL, "How long a document's recorded state is kept after its last write. Must cover the audit stream's retention so no redelivered event can outlive the record that orders it.")
	fs.StringVar(&o.NatsTLSCA, "nats-tls-ca", o.NatsTLSCA, "The path to the NATS TLS CA file.")
	fs.StringVar(&o.NatsTLSCert, "nats-tls-cert", o.NatsTLSCert, "The path to the NATS TLS certificate file.")
	fs.StringVar(&o.NatsTLSKey, "nats-tls-key", o.NatsTLSKey, "The path to the NATS TLS key file.")

	fs.StringVar(&o.MeilisearchDomain, "meilisearch-domain", o.MeilisearchDomain, "Domain of the Meilisearch instance.")
	fs.DurationVar(&o.MeilisearchTaskWaitTimeout, "meilisearch-task-wait-timeout", o.MeilisearchTaskWaitTimeout, "Maximum time to wait for a Meilisearch task to complete before the batch is nacked and redelivered. This is a backstop against a wedged Meilisearch, not a throughput knob: a running flush heartbeats its messages every batch-ack-progress-interval, so the batch stays alive for as long as it waits and this no longer needs to sit under the consumer ackWait.")
	fs.DurationVar(&o.MeilisearchTaskPollInterval, "meilisearch-task-poll-interval", o.MeilisearchTaskPollInterval, "How often to poll Meilisearch for task completion while waiting.")
	fs.DurationVar(&o.BatchFlushTimeout, "batch-flush-timeout", o.BatchFlushTimeout, "Maximum time one flush may run, enqueue and task wait together, before it frees its slot and its batch is nacked and redelivered. It bounds how long a slow Meilisearch can hold the flush slots, and so what /healthz must tolerate.")
	fs.DurationVar(&o.MeilisearchHTTPTimeout, "meilisearch-http-timeout", o.MeilisearchHTTPTimeout, "Timeout for HTTP requests to Meilisearch.")
	fs.IntVar(&o.MeilisearchChunkSize, "meilisearch-chunk-size", o.MeilisearchChunkSize, "The number of documents to process in a single chunk.")
	fs.IntVar(&o.BatchSize, "batch-size", o.BatchSize, "The batch size for upserts and deletes.")
	fs.DurationVar(&o.FlushInterval, "flush-interval", o.FlushInterval, "The flush interval for upserts and deletes.")
	fs.IntVar(&o.MeilisearchMaxRetries, "meilisearch-max-retries", o.MeilisearchMaxRetries, "The maximum number of retries for transient Meilisearch errors.")
	fs.DurationVar(&o.MeilisearchRetryDelay, "meilisearch-retry-delay", o.MeilisearchRetryDelay, "The base delay between Meilisearch retries.")
	// Each in-flight flush fans out one upload per index, so this must exceed
	// batch-max-inflight-flushes times the policy count or uploads throttle here
	// instead of at the in-flight cap, leaving flushes stalled while holding their
	// slots.
	fs.IntVar(&o.BatchMaxConcurrentUploads, "batch-max-concurrent-uploads", o.BatchMaxConcurrentUploads, "The maximum number of concurrent uploads to Meilisearch. Keep it above batch-max-inflight-flushes times the number of index policies, since each flush issues one upload per index.")
	fs.IntVar(&o.BatchMaxInFlightFlushes, "batch-max-inflight-flushes", o.BatchMaxInFlightFlushes, "The maximum number of flushes in flight at once. Each in-flight flush pins its batch of NATS messages in memory, so this bounds the indexer's memory use and applies backpressure to the consumer. The default is tuned against measured Meilisearch task latency; see indexer.DefaultMaxInFlightFlushes before changing it.")

	fs.DurationVar(&o.BatchAckProgressInterval, "batch-ack-progress-interval", o.BatchAckProgressInterval, "How often a running flush tells JetStream its messages are still in progress, extending ackWait. Must stay comfortably under the consumer ackWait so a heartbeat always lands inside the window.")

	fs.StringVar(&o.MetricsBindAddress, "metrics-bind-address", o.MetricsBindAddress, "The address the metrics endpoint binds to. Set to an empty string to disable metrics serving.")
	fs.StringVar(&o.HealthProbeBindAddress, "health-probe-bind-address", o.HealthProbeBindAddress, "The address the /readyz and /healthz probe endpoints bind to. Set to an empty string to disable them.")
	fs.DurationVar(&o.LivenessStallThreshold, "liveness-stall-threshold", o.LivenessStallThreshold, "How long a batcher's flush loop may go without completing a turn before /healthz fails. The loop turns every flush-interval whether or not messages arrive, and blocks only while every flush slot is held, so this must exceed the longest a flush can legitimately take.")
	fs.DurationVar(&o.ConsumerDetachGrace, "consumer-detach-grace", o.ConsumerDetachGrace, "How long a JetStream consumer may stay stopped after attaching, while the indexer retries attaching it, before /healthz fails. /readyz fails for as long as it is stopped.")

	// Multi-tenancy
	fs.BoolVar(&o.EnableMultiTenancy, "enable-multi-tenancy", o.EnableMultiTenancy, "Enable multi-tenant mode to index resources from all project control planes.")
}

// Validate checks if the resource indexer options are valid.
func (o *ResourceIndexerOptions) Validate() error {
	if o.NatsURL == "" {
		return fmt.Errorf("nats-url must be set")
	}
	if o.NatsAuditConsumerName == "" {
		return fmt.Errorf("nats-consummer-name must be set")
	}
	if o.NatsStreamName == "" {
		return fmt.Errorf("nats-stream-name must be set")
	}
	if o.NatsReindexStream == "" {
		return fmt.Errorf("nats-reindex-stream must be set")
	}
	if o.NatsReindexConsumerName == "" {
		return fmt.Errorf("nats-reindex-consumer-name must be set")
	}
	if o.NatsDocStateBucket == "" {
		return fmt.Errorf("nats-doc-state-bucket must be set")
	}
	if o.NatsDocStateReplicas < 1 {
		return fmt.Errorf("nats-doc-state-replicas must be at least 1")
	}
	if o.NatsDocStateMaxBytes <= 0 {
		return fmt.Errorf("nats-doc-state-max-bytes must be greater than 0")
	}
	if o.NatsDocStateTimeout <= 0 {
		return fmt.Errorf("nats-doc-state-timeout must be greater than 0")
	}
	if o.DocStateTTL < time.Hour {
		return fmt.Errorf("doc-state-ttl must be at least 1h")
	}
	if o.MeilisearchDomain == "" {
		return fmt.Errorf("meilisearch-domain must be set")
	}
	if os.Getenv("MEILISEARCH_API_KEY") == "" {
		return fmt.Errorf("meilisearch-api-key must be set")
	}
	if o.MeilisearchChunkSize < 500 {
		return fmt.Errorf("meilisearch-chunk-size must be greater than 500")
	}
	if o.BatchSize < 500 {
		return fmt.Errorf("batch-size must be greater than 500")
	}
	if o.FlushInterval < 1*time.Second {
		return fmt.Errorf("flush-interval must be greater than 1s")
	}
	if o.MeilisearchMaxRetries < 1 {
		return fmt.Errorf("meilisearch-max-retries must be greater than 0")
	}
	if o.MeilisearchRetryDelay < 0 {
		return fmt.Errorf("meilisearch-retry-delay must be non-negative")
	}
	// Each in-flight flush issues one upload per index, so the upload semaphore
	// must accommodate every in-flight flush's per-index uploads at once.
	// Otherwise flushes stall waiting on the upload semaphore while still holding
	// their flush slots, and the memory those batches pin is held longer than the
	// in-flight cap implies.
	if minUploads := o.BatchMaxInFlightFlushes * indexesPerFlushBudget; o.BatchMaxConcurrentUploads < minUploads {
		return fmt.Errorf("batch-max-concurrent-uploads %d must be at least batch-max-inflight-flushes (%d) times the per-flush index fan-out (%d) = %d", o.BatchMaxConcurrentUploads, o.BatchMaxInFlightFlushes, indexesPerFlushBudget, minUploads)
	}
	if o.BatchMaxInFlightFlushes < 1 {
		return fmt.Errorf("batch-max-inflight-flushes must be greater than 0")
	}
	if o.MeilisearchTaskWaitTimeout <= 0 {
		return fmt.Errorf("meilisearch-task-wait-timeout must be greater than 0")
	}
	if o.MeilisearchTaskPollInterval <= 0 {
		return fmt.Errorf("meilisearch-task-poll-interval must be greater than 0")
	}
	if o.BatchAckProgressInterval <= 0 {
		return fmt.Errorf("batch-ack-progress-interval must be greater than 0")
	}
	// A running flush heartbeats its messages every BatchAckProgressInterval, so
	// the Meilisearch task wait no longer counts against ackWait. What must hold
	// instead is that a heartbeat always lands well inside the window: at
	// heartbeatMargin intervals per ackWait, the spare ones can be lost or delayed
	// before JetStream gives up on a message that is still being indexed. The ackWait lives on the consumer
	// manifest and is not visible to this process, so the shipped value is
	// asserted here.
	//
	// Residual case, accepted rather than modelled: a prefetched message can sit
	// in the consumer's buffer waiting for the handler while an earlier queue call
	// blocks on a flush slot, and nothing heartbeats a message the batcher has not
	// been handed yet. Under a deep backlog that wait can exceed ackWait and
	// redeliver up to the 500-message prefetch window per pod. The redelivered
	// work is idempotent upserts and deletes, so it costs throughput rather than
	// correctness; the backpressure warning log and a rise in the
	// search_indexer_flush_slot_wait_seconds histogram are the signal that it is
	// happening.
	if budget := heartbeatMargin * o.BatchAckProgressInterval; budget > consumerAckWait {
		return fmt.Errorf("%d * batch-ack-progress-interval is %s, which exceeds the consumer ackWait of %s: lower batch-ack-progress-interval", heartbeatMargin, budget, consumerAckWait)
	}
	if o.BatchFlushTimeout < o.MeilisearchTaskWaitTimeout {
		return fmt.Errorf("batch-flush-timeout %s must be at least meilisearch-task-wait-timeout %s", o.BatchFlushTimeout, o.MeilisearchTaskWaitTimeout)
	}
	if floor := o.livenessStallFloor(); o.LivenessStallThreshold < floor {
		return fmt.Errorf("liveness-stall-threshold %s must be at least %s, twice the longest a flush can hold the loop (batch-flush-timeout + flush-interval)", o.LivenessStallThreshold, floor)
	}
	if o.ConsumerDetachGrace < time.Minute {
		return fmt.Errorf("consumer-detach-grace %s must be at least 1m, so a consumer has time to re-attach", o.ConsumerDetachGrace)
	}

	return nil
}

// docStateBucketConfig is the configuration the document state bucket is
// created with, and held to when the indexer manages it.
func (o *ResourceIndexerOptions) docStateBucketConfig() jetstream.KeyValueConfig {
	return jetstream.KeyValueConfig{
		Bucket:      o.NatsDocStateBucket,
		Description: "Newest indexed state per document, shared by search indexer replicas to keep writes in resourceVersion order",
		History:     1,
		TTL:         o.DocStateTTL,
		MaxBytes:    o.NatsDocStateMaxBytes,
		Storage:     jetstream.FileStorage,
		Replicas:    o.NatsDocStateReplicas,
	}
}

func (o *ResourceIndexerOptions) livenessStallFloor() time.Duration {
	return 2 * (o.BatchFlushTimeout + o.FlushInterval)
}

func (o *ResourceIndexerOptions) Complete() error {
	return nil
}

// NewIndexerCommand creates the indexer subcommand.
func NewIndexerCommand() *cobra.Command {
	o := NewResourceIndexerOptions()

	cmd := &cobra.Command{
		Use:   "indexer",
		Short: "Start the resource indexer",
		Long:  `Start the resource indexer to consume audit logs and index resources.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := o.Complete(); err != nil {
				return err
			}
			if err := o.Validate(); err != nil {
				return err
			}
			return Run(o, cmd.Context())
		},
	}

	o.AddFlags(cmd.Flags())

	return cmd
}

// Run starts the indexer consumer
func Run(o *ResourceIndexerOptions, ctx context.Context) error {
	ctrllog.SetLogger(klog.NewKlogr())

	if err := serveMetrics(ctx, o.MetricsBindAddress); err != nil {
		return err
	}

	health := newProbes(o.LivenessStallThreshold, o.ConsumerDetachGrace)
	if err := serveHTTP(ctx, "health probe", o.HealthProbeBindAddress, health.mux()); err != nil {
		return err
	}

	// Build a scheme and REST config for the controller-runtime cache.
	scheme := runtime.NewScheme()
	if err := searchv1alpha1.AddToScheme(scheme); err != nil {
		return fmt.Errorf("failed to add v1alpha1 scheme: %w", err)
	}

	cfg, err := config.GetConfig()
	if err != nil {
		return fmt.Errorf("failed to get kubeconfig: %w", err)
	}

	// Create a controller-runtime cache that uses a watch stream (informer)
	// to keep ResourceIndexPolicies in-sync.
	k8sCache, err := runtimecache.New(cfg, runtimecache.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("failed to create controller-runtime cache: %w", err)
	}

	// Create and start the policy cache
	indexPolicyCache, err := indexer.NewPolicyCache(k8sCache, true)
	if err != nil {
		return fmt.Errorf("failed to create policy cache: %w", err)
	}

	reindexPolicyCache, err := indexer.NewPolicyCache(k8sCache, false)
	if err != nil {
		return fmt.Errorf("failed to create policy cache: %w", err)
	}

	// Register handlers for both caches. They share the same underlying informer.
	if err := indexPolicyCache.RegisterHandlers(ctx); err != nil {
		return fmt.Errorf("failed to register index policy handlers: %w", err)
	}
	if err := reindexPolicyCache.RegisterHandlers(ctx); err != nil {
		return fmt.Errorf("failed to register reindex policy handlers: %w", err)
	}

	// Start the shared cache and wait for it to be synced.
	go func() {
		klog.Info("Starting shared Kubernetes cache...")
		if err := k8sCache.Start(ctx); err != nil {
			klog.Fatalf("Kubernetes cache stopped with error: %v", err)
		}
	}()

	klog.Info("Waiting for cache to sync...")
	if !k8sCache.WaitForCacheSync(ctx) {
		return fmt.Errorf("failed to sync Kubernetes cache")
	}
	klog.Info("Cache synced successfully")
	health.cacheSynced.Store(true)

	// Connect to NATS
	klog.Infof("Connecting to NATS at %s...", o.NatsURL)

	var natsOpts []nats.Option
	if o.NatsTLSCert != "" && o.NatsTLSKey != "" {
		if o.NatsTLSCA != "" {
			klog.Infof("Using NATS TLS CA from %s", o.NatsTLSCA)
			natsOpts = append(natsOpts, nats.RootCAs(o.NatsTLSCA))
		}
		klog.Infof("Using NATS TLS cert from %s and key from %s", o.NatsTLSCert, o.NatsTLSKey)
		natsOpts = append(natsOpts, nats.ClientCert(o.NatsTLSCert, o.NatsTLSKey))
	}

	natsOpts = append(natsOpts, nats.MaxReconnects(-1))

	nc, err := nats.Connect(o.NatsURL, natsOpts...)
	if err != nil {
		return fmt.Errorf("failed to connect to NATS: %w", err)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("failed to create JetStream context: %w", err)
	}

	auditStream, err := js.Stream(ctx, o.NatsStreamName)
	if err != nil {
		return fmt.Errorf("failed to get stream %s: %w", o.NatsStreamName, err)
	}

	// Consumer is declared in config/components/nats-config/nats-consumer.yaml
	auditConsumer, err := auditStream.Consumer(ctx, o.NatsAuditConsumerName)
	if err != nil {
		return fmt.Errorf("failed to get consumer %s: %w", o.NatsAuditConsumerName, err)
	}

	auditInfo, err := auditConsumer.Info(ctx)
	if err != nil {
		return fmt.Errorf("failed to get info for consumer %s: %w", o.NatsAuditConsumerName, err)
	}
	if err := checkAckWait(o.NatsAuditConsumerName, auditInfo.Config.AckWait, o.BatchAckProgressInterval); err != nil {
		return err
	}

	// ── Re-index consumer (separate REINDEX_EVENTS stream) ──────────────────
	// The stream is declared in config/components/nats-streams/reindex-stream.yaml
	reindexStream, err := js.Stream(ctx, o.NatsReindexStream)
	if err != nil {
		return fmt.Errorf("failed to get re-index stream %s: %w", o.NatsReindexStream, err)
	}

	// Consumer is declared in config/components/nats-config/nats-consumer.yaml
	reindexJSConsumer, err := reindexStream.Consumer(ctx, o.NatsReindexConsumerName)
	if err != nil {
		return fmt.Errorf("failed to get re-index consumer %s: %w", o.NatsReindexConsumerName, err)
	}

	reindexInfo, err := reindexJSConsumer.Info(ctx)
	if err != nil {
		return fmt.Errorf("failed to get info for re-index consumer %s: %w", o.NatsReindexConsumerName, err)
	}
	if err := checkAckWait(o.NatsReindexConsumerName, reindexInfo.Config.AckWait, o.BatchAckProgressInterval); err != nil {
		return err
	}

	// ── Meilisearch client ──────────────────────────────────────────────────
	searchClient, err := meilisearch.NewSDKClient(meilisearch.SDKConfig{
		Domain:       o.MeilisearchDomain,
		APIKey:       os.Getenv("MEILISEARCH_API_KEY"),
		WaitTimeout:  o.MeilisearchTaskWaitTimeout,
		PollInterval: o.MeilisearchTaskPollInterval,
		ChunkSize:    o.MeilisearchChunkSize,
		HTTPTimeout:  o.MeilisearchHTTPTimeout,
		MaxRetries:   o.MeilisearchMaxRetries,
		RetryDelay:   o.MeilisearchRetryDelay,
	})
	if err != nil {
		return fmt.Errorf("failed to create search client: %w", err)
	}

	// The bucket is owned by the indexer rather than declared alongside the
	// consumers because every replica, and the re-index path, must agree on
	// the one arbiter for a document's newest state.
	docStateKV, err := openDocStateBucket(ctx, js, o.docStateBucketConfig(), o.NatsDocStateManageBucket)
	if err != nil {
		return err
	}

	batchConfig := indexer.BatchConfig{
		BatchSize:            o.BatchSize,
		FlushInterval:        o.FlushInterval,
		MaxConcurrentUploads: o.BatchMaxConcurrentUploads,
		MaxInFlightFlushes:   o.BatchMaxInFlightFlushes,
		AckProgressInterval:  o.BatchAckProgressInterval,
		FlushTimeout:         o.BatchFlushTimeout,
		ChunkSize:            o.MeilisearchChunkSize,
		DocState:             indexer.NewNATSDocStateStore(docStateKV, o.NatsDocStateTimeout),
	}
	health.checkDocState(docStateBucketCheck(docStateKV, o.NatsDocStateTimeout))

	// Create separate batchers for audit events and re-indexing events
	// so they don't block each other and can be tuned independently if needed.
	auditBatcher := indexer.NewBatcher(searchClient, batchConfig)
	reindexBatcher := indexer.NewBatcher(searchClient, batchConfig)

	// Start both batchers
	auditBatcher.Start(ctx)
	reindexBatcher.Start(ctx)
	health.watch("audit", auditBatcher)
	health.watch("reindex", reindexBatcher)

	auditIdx := indexer.NewIndexer(auditConsumer, indexPolicyCache, auditBatcher, o.EnableMultiTenancy)
	reindexIdx := indexer.NewReindexConsumer(reindexJSConsumer, reindexPolicyCache, reindexBatcher, o.EnableMultiTenancy)

	klog.Info("Starting audit indexer and re-index consumer...")
	health.watchConsumer("audit", auditIdx)
	health.watchConsumer("reindex", reindexIdx)

	consumerCtx, cancelConsumers := context.WithCancel(ctx)
	defer cancelConsumers()

	errCh := make(chan error, 2)

	go func() {
		if err := auditIdx.Start(consumerCtx); err != nil {
			errCh <- fmt.Errorf("audit indexer: %w", err)
		} else {
			errCh <- nil
		}
	}()

	go func() {
		if err := reindexIdx.Start(consumerCtx); err != nil {
			errCh <- fmt.Errorf("reindex consumer: %w", err)
		} else {
			errCh <- nil
		}
	}()

	go func() {
		for _, attached := range []<-chan struct{}{auditIdx.Attached(), reindexIdx.Attached()} {
			select {
			case <-attached:
			case <-consumerCtx.Done():
				return
			}
		}
		klog.Info("JetStream consumers attached; indexer is ready")
		health.consumersAttached.Store(true)
	}()

	select {
	case err := <-errCh:
		cancelConsumers()
		return err
	case <-ctx.Done():
		return nil
	}
}

// checkAckWait checks the heartbeat interval against a consumer's live ackWait,
// which can disagree with consumerAckWait: the constant tracks the manifest, but
// the NACK reconcile and this pod's rollout are not ordered, and whether NACK
// applies an AckWait change to an existing durable consumer is unverified, so a
// long-lived consumer can still be running with the value it was created with.
//
// The rule is deliberately looser than Validate()'s. Failing on the full
// heartbeatMargin would crashloop every pod of a rollout that landed before the
// consumer was reconciled, taking down indexing to protect it. So a shortfall
// against that margin is only a warning: the batch still gets heartbeats, just
// with less room for one to be lost. It is an error only when fewer than
// heartbeatHardFloor heartbeats fit in the window, where a single delayed tick
// means JetStream redelivers messages that are still being indexed.
func checkAckWait(name string, ackWait time.Duration, progress time.Duration) error {
	klog.Infof("Consumer %s has a live ackWait of %s; heartbeating in-flight batches every %s", name, ackWait, progress)

	if budget := heartbeatHardFloor * progress; budget > ackWait {
		return fmt.Errorf("consumer %s has a live ackWait of %s, but %d * batch-ack-progress-interval is %s, so a heartbeat can miss the window entirely: lower batch-ack-progress-interval or bring the consumer up to the %s the manifest expects",
			name, ackWait, heartbeatHardFloor, budget, consumerAckWait)
	}

	if budget := heartbeatMargin * progress; budget > ackWait {
		klog.Warningf("Consumer %s has a live ackWait of %s, which is under the %s that %d * batch-ack-progress-interval (%s) wants: heartbeats still fit, but only just. Expected the manifest value of %s; check whether the consumer has been reconciled.",
			name, ackWait, budget, heartbeatMargin, progress, consumerAckWait)
	}

	return nil
}

func serveMetrics(ctx context.Context, addr string) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", legacyregistry.Handler())
	return serveHTTP(ctx, "metrics", addr, mux)
}

// serveHTTP binds addr synchronously, so a port clash fails startup, and shuts
// the server down when ctx is cancelled. An empty address disables it.
func serveHTTP(ctx context.Context, name, addr string, handler http.Handler) error {
	if addr == "" {
		klog.Infof("The %s endpoint is disabled", name)
		return nil
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to bind %s endpoint on %s: %w", name, addr, err)
	}

	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		klog.Infof("Serving %s on %s", name, listener.Addr())
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			klog.Errorf("The %s server failed: %v", name, err)
		}
	}()

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			klog.Errorf("Failed to shut down the %s server: %v", name, err)
		}
	}()

	return nil
}
