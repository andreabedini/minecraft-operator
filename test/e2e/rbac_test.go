//go:build e2e

package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/onsi/gomega"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/andreabedini/minecraft-operator/api/v1alpha1"
)

// TestViewAggregation checks that the built-in view ClusterRole covers
// MinecraftInstances, through the aggregate-to-view role in config/rbac, and
// still keeps the supervisor Secret out of reach.
func TestViewAggregation(t *testing.T) {
	const viewer = "viewer"

	view := features.New("the view role reads instances").
		WithLabel("tier", "e2e").
		Assess("a subject bound to view can read instances but not secrets", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			h := newHarness(ctx, t, cfg)
			sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: viewer}}
			h.g.Expect(h.c.Create(ctx, sa)).To(gomega.Succeed())
			rb := &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: viewer},
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "view"},
				Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: testNamespace, Name: viewer}},
			}
			h.g.Expect(h.c.Create(ctx, rb)).To(gomega.Succeed())

			user := "system:serviceaccount:" + testNamespace + ":" + viewer
			allowed := func(attrs authorizationv1.ResourceAttributes) func() bool {
				return func() bool {
					sar := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
						User:               user,
						ResourceAttributes: &attrs,
					}}
					h.g.Expect(h.c.Create(ctx, sar)).To(gomega.Succeed())
					return sar.Status.Allowed
				}
			}
			instances := func(verb, sub string) authorizationv1.ResourceAttributes {
				return authorizationv1.ResourceAttributes{
					Namespace:   testNamespace,
					Verb:        verb,
					Group:       v1alpha1.GroupVersion.Group,
					Resource:    "minecraftinstances",
					Subresource: sub,
				}
			}

			// The aggregation controller fills view in asynchronously.
			for _, verb := range []string{"get", "list", "watch"} {
				h.g.Eventually(allowed(instances(verb, ""))).WithTimeout(30*time.Second).WithPolling(poll).Should(gomega.BeTrue(), "view cannot %s minecraftinstances", verb)
			}
			h.g.Expect(allowed(instances("get", "status"))()).To(gomega.BeTrue(), "view cannot get minecraftinstances/status")
			h.g.Expect(allowed(instances("update", ""))()).To(gomega.BeFalse(), "view can update minecraftinstances")
			h.g.Expect(allowed(authorizationv1.ResourceAttributes{Namespace: testNamespace, Verb: "get", Resource: "secrets"})()).To(gomega.BeFalse(), "view can read secrets")
			return ctx
		}).Feature()

	testenv.Test(t, view)
}
