package tenant

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	policyevaluation "go.miloapis.net/search/internal/policy/evaluation"
	"go.miloapis.net/search/pkg/apis/search/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// spyFilterDeleteClient records calls to DeleteDocumentsByFilter.
type spyFilterDeleteClient struct {
	calls []deleteByFilterCall
	err   error // optional error to return on every call
}

type deleteByFilterCall struct {
	indexUID string
	filter   string
}

func (s *spyFilterDeleteClient) DeleteDocumentsByFilter(indexUID string, filter string) error {
	s.calls = append(s.calls, deleteByFilterCall{indexUID: indexUID, filter: filter})
	return s.err
}

// stubPolicyCacheReader is a simple in-memory implementation of policyCacheReader.
type stubPolicyCacheReader struct {
	policies []*policyevaluation.CachedPolicy
}

func (s *stubPolicyCacheReader) GetPolicies() []*policyevaluation.CachedPolicy {
	return s.policies
}

// newStubPolicyCache builds a stubPolicyCacheReader from a list of v1alpha1 policies.
// Only the Policy and Status fields are populated; CEL compilation is skipped
// because ProjectWatcher only reads Policy.Status.IndexName — it never evaluates.
func newStubPolicyCache(policies ...*v1alpha1.ResourceIndexPolicy) *stubPolicyCacheReader {
	cached := make([]*policyevaluation.CachedPolicy, 0, len(policies))
	for _, p := range policies {
		cached = append(cached, &policyevaluation.CachedPolicy{Policy: p})
	}
	return &stubPolicyCacheReader{policies: cached}
}

func TestProjectWatcher_OnTenantDisengaged_RejectsSpecialCharacters(t *testing.T) {
	spy := &spyFilterDeleteClient{}

	policy := &v1alpha1.ResourceIndexPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-policy"},
		Status:     v1alpha1.ResourceIndexPolicyStatus{IndexName: "pod-index"},
	}

	w := &ProjectWatcher{
		policyCache: newStubPolicyCache(policy),
		searchSDK:   spy,
	}

	// A tenant name containing a double-quote must be rejected to prevent filter
	// injection into Meilisearch filter expressions.
	w.OnTenantDisengaged(`evil"name`)

	assert.Empty(t, spy.calls, "DeleteDocumentsByFilter must NOT be called for tenant names with special characters")
}

func TestProjectWatcher_OnTenantDisengaged_RejectsBackslash(t *testing.T) {
	spy := &spyFilterDeleteClient{}

	policy := &v1alpha1.ResourceIndexPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-policy"},
		Status:     v1alpha1.ResourceIndexPolicyStatus{IndexName: "pod-index"},
	}

	w := &ProjectWatcher{
		policyCache: newStubPolicyCache(policy),
		searchSDK:   spy,
	}

	w.OnTenantDisengaged(`evil\name`)

	assert.Empty(t, spy.calls, "DeleteDocumentsByFilter must NOT be called for tenant names containing backslashes")
}

func TestProjectWatcher_OnTenantDisengaged_CallsDeleteByFilter(t *testing.T) {
	spy := &spyFilterDeleteClient{}

	policy := &v1alpha1.ResourceIndexPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-policy"},
		Status:     v1alpha1.ResourceIndexPolicyStatus{IndexName: "pod-index"},
	}

	w := &ProjectWatcher{
		policyCache: newStubPolicyCache(policy),
		searchSDK:   spy,
	}

	w.OnTenantDisengaged("my-project")

	require.Len(t, spy.calls, 1, "DeleteDocumentsByFilter should be called once per ready policy")
	assert.Equal(t, "pod-index", spy.calls[0].indexUID)
	assert.Equal(t, `_tenant_type = "Project" AND _tenant = "my-project"`, spy.calls[0].filter)
}

func TestProjectWatcher_OnTenantDisengaged_SkipsPoliciesWithNoIndexName(t *testing.T) {
	spy := &spyFilterDeleteClient{}

	// Policy with an empty IndexName should be skipped.
	policy := &v1alpha1.ResourceIndexPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "uninitialized-policy"},
		Status:     v1alpha1.ResourceIndexPolicyStatus{IndexName: ""},
	}

	w := &ProjectWatcher{
		policyCache: newStubPolicyCache(policy),
		searchSDK:   spy,
	}

	w.OnTenantDisengaged("my-project")

	assert.Empty(t, spy.calls, "DeleteDocumentsByFilter must not be called when policy has no IndexName")
}

func TestProjectWatcher_OnTenantDisengaged_MultiplePolicies(t *testing.T) {
	spy := &spyFilterDeleteClient{}

	makePolicy := func(name, indexName string) *v1alpha1.ResourceIndexPolicy {
		return &v1alpha1.ResourceIndexPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Status:     v1alpha1.ResourceIndexPolicyStatus{IndexName: indexName},
		}
	}

	w := &ProjectWatcher{
		policyCache: newStubPolicyCache(
			makePolicy("policy-a", "index-a"),
			makePolicy("policy-b", "index-b"),
		),
		searchSDK: spy,
	}

	w.OnTenantDisengaged("tenant-x")

	assert.Len(t, spy.calls, 2, "DeleteDocumentsByFilter should be called once per policy with an IndexName")
	for _, call := range spy.calls {
		assert.Equal(t, `_tenant_type = "Project" AND _tenant = "tenant-x"`, call.filter)
	}
}

type filterIndex struct {
	t    *testing.T
	docs map[string][]map[string]string
}

func (f *filterIndex) DeleteDocumentsByFilter(indexUID string, filter string) error {
	clauses := strings.Split(filter, " AND ")
	kept := f.docs[indexUID][:0]
	for _, doc := range f.docs[indexUID] {
		if !f.matches(doc, clauses) {
			kept = append(kept, doc)
		}
	}
	f.docs[indexUID] = kept
	return nil
}

func (f *filterIndex) matches(doc map[string]string, clauses []string) bool {
	for _, clause := range clauses {
		field, quoted, ok := strings.Cut(clause, " = ")
		require.True(f.t, ok, "unsupported filter clause %q", clause)
		value := strings.Trim(quoted, `"`)
		if !strings.EqualFold(doc[field], value) {
			return false
		}
	}
	return true
}

func TestProjectWatcher_OnTenantDisengaged_KeepsSameNamedOwners(t *testing.T) {
	doc := func(tenantType, tenant string) map[string]string {
		return map[string]string{"_tenant_type": tenantType, "_tenant": tenant}
	}
	index := &filterIndex{t: t, docs: map[string][]map[string]string{
		"pod-index": {
			doc("Project", "acme"),
			doc("Organization", "acme"),
			doc("User", "acme"),
			doc("unscoped", "unscoped"),
			doc("Project", "other"),
		},
	}}

	policy := &v1alpha1.ResourceIndexPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-policy"},
		Status:     v1alpha1.ResourceIndexPolicyStatus{IndexName: "pod-index"},
	}
	w := &ProjectWatcher{policyCache: newStubPolicyCache(policy), searchSDK: index}

	w.OnTenantDisengaged("acme")
	w.OnTenantDisengaged("unscoped")

	assert.ElementsMatch(t, []map[string]string{
		doc("Organization", "acme"),
		doc("User", "acme"),
		doc("unscoped", "unscoped"),
		doc("Project", "other"),
	}, index.docs["pod-index"])
}
