package indexer

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"sync"

	"github.com/nats-io/nats.go/jetstream"
	"go.miloapis.net/search/internal/ownership"
	policyevaluation "go.miloapis.net/search/internal/policy/evaluation"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/klog/v2"
)

// Indexer is the component responsible for indexing resources.
type Indexer struct {
	consumer           jetstream.Consumer
	policyCache        *PolicyCache
	batcher            *Batcher
	enableMultiTenancy bool
	mu                 sync.Mutex
	attached           startSignal
}

type auditEvent struct {
	AuditID     string            `json:"auditID"`
	Verb        string            `json:"verb"`
	RequestURI  string            `json:"requestURI"`
	Annotations map[string]string `json:"annotations"`
	User        struct {
		Extra map[string][]string `json:"extra"`
	} `json:"user"`
	ObjectRef struct {
		APIGroup   string `json:"apiGroup"`
		APIVersion string `json:"apiVersion"`
		Resource   string `json:"resource"`
		Name       string `json:"name"`
		Namespace  string `json:"namespace"`
		UID        string `json:"uid"`
	} `json:"objectRef"`
	ResponseObject map[string]any `json:"responseObject"`
}

// extractTenantFromAuditEvent extracts tenant identity from the audit event.
// It reads exclusively from the top-level audit event annotations:
//   - ScopeTypeAnnotationKey ("platform.miloapis.com/scope.type") for the tenant type
//   - ScopeNameAnnotationKey ("platform.miloapis.com/scope.name") for the tenant name
//
// Falls back to "platform"/"platform" when the annotations are absent or not set.
func extractTenantFromAuditEvent(event *auditEvent) (tenantName string, tenantType string) {
	tenantName = tenantTypePlatform
	tenantType = tenantTypePlatform

	if event.Annotations == nil {
		return
	}

	caser := cases.Title(language.Und)

	if v, ok := event.Annotations[ScopeTypeAnnotationKey]; ok && v != "" {
		// Normalize to title-case to match Milo's scope annotation conventions
		// (e.g. the annotation value "project" becomes "Project").
		// Exception: "platform" is a fallback default and stays lowercase.
		if v != tenantTypePlatform {
			tenantType = caser.String(v)
		} else {
			tenantType = v
		}
	}

	if v, ok := event.Annotations[ScopeNameAnnotationKey]; ok && v != "" {
		tenantName = v
	}

	return
}

func tenantForEvent(event *auditEvent, obj *unstructured.Unstructured, multiTenant bool) (tenantName string, tenantType string) {
	tenantName, tenantType = extractTenantFromAuditEvent(event)
	if !multiTenant {
		return tenantName, tenantType
	}

	scoped := event.Annotations[ScopeTypeAnnotationKey] != ""
	if scoped && tenantType != tenantTypeGlobal && tenantType != tenantTypePlatform {
		if event.Annotations[ScopeNameAnnotationKey] == "" {
			return ownership.Unscoped, ownership.Unscoped
		}
		return tenantName, tenantType
	}
	if owner, ok := ownership.FromObject(obj); ok {
		return owner.Name, owner.Type
	}
	if scoped {
		return tenantName, tenantType
	}
	return ownership.Unscoped, ownership.Unscoped
}

// NewIndexer creates a new Indexer instance.
func NewIndexer(consumer jetstream.Consumer, policyCache *PolicyCache, batcher *Batcher, multiTenant bool) *Indexer {
	return &Indexer{
		consumer:           consumer,
		policyCache:        policyCache,
		batcher:            batcher,
		enableMultiTenancy: multiTenant,
	}
}

var upsertVerbs = map[string]bool{"create": true, "update": true, "patch": true}

const (
	deleteVerb = "delete"
	// tenantTypePlatform mirrors tenant.TenantTypePlatform. A local copy is used
	// to avoid an import cycle: internal/tenant/project_watcher.go already
	// imports internal/indexer, so internal/indexer cannot import internal/tenant.
	tenantTypePlatform = "platform"
	tenantTypeGlobal   = "Global"

	// Scope annotation keys from resource metadata. Tenant identity is derived
	// exclusively from these annotations on the ResponseObject.
	ScopeTypeAnnotationKey = "platform.miloapis.com/scope.type"
	ScopeNameAnnotationKey = "platform.miloapis.com/scope.name"
)

// Start starts the indexer consumer loop.
// Note: the Batcher must be started separately by the caller (via batcher.Start)
// before calling this method. This allows multiple Indexer instances to share a
// single Batcher without starting its flush goroutine more than once.
func (i *Indexer) Start(ctx context.Context) error {

	// Consume messages
	cons, err := i.consumer.Consume(func(msg jetstream.Msg) {
		// Parse the audit event
		var event auditEvent

		if err := json.Unmarshal(msg.Data(), &event); err != nil {
			klog.Errorf("Failed to unmarshal audit event: %v", err)
			msg.Ack()
			return
		}

		// A dry-run request is audited like a real one, with a response object
		// that carries a uid, but it never persisted anything: indexing a
		// dry-run create would publish an object that does not exist, and a
		// dry-run delete would remove one that does.
		if isDryRun(&event) {
			klog.V(4).Infof("Skipping dry-run %s of %s %s/%s (auditID: %s)",
				event.Verb, event.ObjectRef.Resource, event.ObjectRef.Namespace, event.ObjectRef.Name, event.AuditID)
			msg.Ack()
			return
		}

		// Handle deletions separately
		if event.Verb == deleteVerb {
			i.handleDelete(msg, &event)
			return
		}

		// If NO response object OR NOT an upsert verb, skip it.
		if event.ResponseObject == nil || !upsertVerbs[event.Verb] {
			msg.Ack()
			return
		}

		// Build unstructured from responseObject if present
		obj := &unstructured.Unstructured{Object: event.ResponseObject}

		// Treat create/update/patch events on terminating resources as deletes.
		// For resources with finalizers, the terminal audit event is the update
		// that removes the last finalizer (deletionTimestamp still set) — the
		// physical etcd purge emits no delete-verb event. Upserting here would
		// resurrect the document the earlier delete event just removed.
		if obj.GetDeletionTimestamp() != nil {
			i.handleDelete(msg, &event)
			return
		}

		// Attempt to resolve UID using helper
		resourceUID := resolveUID(&event)
		if resourceUID == "" {
			logMissingUIDDetails(&event)
			msg.Ack()
			return
		}

		// Every persisted write returns the object with its resourceVersion.
		// Without one there is nothing to order the write by, and nothing was
		// written for it to describe.
		if obj.GetResourceVersion() == "" {
			klog.V(2).Infof("Skipping %s of %s %s/%s with no resourceVersion in its response (auditID: %s)",
				event.Verb, event.ObjectRef.Resource, event.ObjectRef.Namespace, event.ObjectRef.Name, event.AuditID)
			msg.Ack()
			return
		}
		resourceVersion := parseResourceVersion(obj.GetResourceVersion())

		// In single-tenant mode, skip non-platform
		// events entirely so that no policy can accidentally queue them.
		tenantName, tenantType := tenantForEvent(&event, obj, i.enableMultiTenancy)
		if !i.enableMultiTenancy && tenantType != tenantTypePlatform {
			msg.Ack()
			return
		}

		// Collect every operation this message produces before handing any of
		// them to the batcher, so they all land in the same batch as the ack.
		var (
			upserts []UpsertOp
			deletes []DeleteOp
		)

		policies := i.policyCache.GetPolicies()
		gvk := obj.GroupVersionKind()

		for _, cp := range policies {
			evalResult, err := cp.Evaluate(obj)
			if err != nil {
				klog.Errorf("Policy %s evaluation error: %v", cp.Policy.Name, err)
				continue
			}

			if evalResult.Matched {
				klog.Infof("Policy %s matched %s resource %s (auditID: %s)",
					cp.Policy.Name, event.Verb, obj.GetName(), event.AuditID)

				// Skip if index name is not set yet
				if cp.Policy.Status.IndexName == "" {
					klog.Warningf("Policy %s matched but has no IndexName in status, skipping index", cp.Policy.Name)
					continue
				}

				// Attach the already-extracted tenant context to the eval result.
				evalResult.Tenant = tenantName
				evalResult.TenantType = tenantType
				evalResult.MultiTenant = i.enableMultiTenancy

				// Transform the matching resource into an indexable document
				doc := evalResult.Transform()

				// Ensure UID is set as primary key if not present in the map under "uid"
				ensureUID(doc, resourceUID)

				upserts = append(upserts, UpsertOp{IndexUID: cp.Policy.Status.IndexName, Doc: doc})
			} else {
				// An update or patch to a resource of the policy's kind that no
				// longer passes its conditions may have been indexed before, so
				// it is deleted. Policies for other kinds never indexed it.
				if (event.Verb == "update" || event.Verb == "patch") && targetsResource(cp, gvk.Group, gvk.Kind) {
					if cp.Policy.Status.IndexName != "" {
						deletes = append(deletes, DeleteOp{
							IndexUID:        cp.Policy.Status.IndexName,
							DocID:           resourceUID,
							ResourceVersion: resourceVersion,
						})
					}
				}
			}
		}

		// If the message wasn't queued for any operation, acknowledge it immediately
		if len(upserts) == 0 && len(deletes) == 0 {
			msg.Ack()
			return
		}

		i.batcher.Submit(&msg, upserts, deletes)

	})
	if err != nil {
		return fmt.Errorf("failed to start consumer: %w", err)
	}
	defer cons.Stop()
	i.attached.fire()

	klog.Info("Indexer started successfully")

	// Wait for context cancellation
	<-ctx.Done()
	klog.Info("Shutting down indexer...")
	return nil
}

// handleDelete queues a delete for the event's resource across every policy
// with an index that targets the resource's type. It is used for delete-verb
// events and for create/update/patch events on terminating resources
// (deletionTimestamp set).
func (i *Indexer) handleDelete(msg jetstream.Msg, event *auditEvent) {
	docID := resolveUID(event)
	if docID == "" {
		logMissingUIDDetails(event)
		msg.Ack()
		return
	}

	group, kind := deletedResourceType(event)

	// Queue delete for all policies of the resource's type since we don't know
	// which one it matched. They are submitted together so the batch that acks
	// this message also owns every delete derived from it.
	var deletes []DeleteOp
	for _, cp := range i.policyCache.GetPolicies() {
		// Skip if index name is not set yet
		if cp.Policy.Status.IndexName == "" {
			continue
		}

		if !targetsResource(cp, group, kind) {
			continue
		}

		deletes = append(deletes, DeleteOp{
			IndexUID:        cp.Policy.Status.IndexName,
			DocID:           docID,
			ResourceVersion: deletedResourceVersion(event),
			ObjectDeleted:   true,
		})
	}

	// No policy has an index yet, so there is nothing to delete from.
	if len(deletes) == 0 {
		msg.Ack()
		return
	}

	i.batcher.Submit(&msg, nil, deletes)
}

// targetsResource reports whether the policy indexes resources of the given
// API group and kind. The version is ignored because a policy targets one
// version while the same object can be written through any served version.
// An empty kind matches every kind in the group.
func targetsResource(cp *policyevaluation.CachedPolicy, group, kind string) bool {
	target := cp.Policy.Spec.TargetResource
	return target.Group == group && (kind == "" || target.Kind == kind)
}

// isDryRun reports whether the event's request asked the API server not to
// persist anything. The audit event records that only in the request URI.
func isDryRun(event *auditEvent) bool {
	if event.RequestURI == "" {
		return false
	}
	u, err := url.Parse(event.RequestURI)
	if err != nil {
		return false
	}
	return u.Query().Has("dryRun")
}

// deletedResourceVersion is the resourceVersion of the object an event
// deletes, when the response carries the object rather than a Status. The
// deletion wins over other writes regardless, so zero only means unknown.
func deletedResourceVersion(event *auditEvent) uint64 {
	if event.ResponseObject == nil {
		return 0
	}
	return parseResourceVersion((&unstructured.Unstructured{Object: event.ResponseObject}).GetResourceVersion())
}

// deletedResourceType returns the API group and kind of the resource an event
// deletes. The kind comes from the response object when it is the resource
// itself, as it is for terminating resources. A delete-verb response is often
// a Status, and the audit objectRef names only the plural resource, so for
// those only the group is known and the kind is returned empty.
func deletedResourceType(event *auditEvent) (group, kind string) {
	if event.ResponseObject != nil {
		gvk := (&unstructured.Unstructured{Object: event.ResponseObject}).GroupVersionKind()
		if gvk.Kind != "" && gvk.Kind != "Status" {
			return gvk.Group, gvk.Kind
		}
	}
	return event.ObjectRef.APIGroup, ""
}
