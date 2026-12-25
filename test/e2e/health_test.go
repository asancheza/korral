//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"os"
	"slices"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/yaml"
)

const recovered = "gpumend.io/recovered-at"

func (e *env) health(node, value string) {
	e.Helper()
	patch := []byte(`{"metadata":{"labels":{"gpumend.io/health":"` + value + `"}}}`)
	_, err := e.CoreV1().Nodes().Patch(e.ctx, node, types.MergePatchType, patch, metav1.PatchOptions{})
	e.must(err)
}

func TestNodeHealth(t *testing.T) {
	e := start(t, 2, 2, map[string]any{"health": map[string]any{"avoidSuspectFrom": 16}})
	e.health("r00-n000", "suspect")
	e.health("r01-n000", "failed")
	time.Sleep(time.Second)

	// One healthy node is left per rack: the gang would rather split than use
	// the suspect one.
	e.create(gang("large", 2, 8))
	e.placed("research", "large", 2)
	got := e.nodes("research", "large")
	slices.Sort(got)
	if !slices.Equal(got, []string{"r00-n001", "r01-n001"}) {
		t.Errorf("placed on %v", got)
	}

	// A small one does use the suspect node, and nobody uses the failed one
	// even without a taint.
	e.create(gang("medium", 1, 8), in(gang("no-room", 1, 8), "product"))
	e.eventually("the suspect node is used", func() bool {
		return len(e.nodes("research", "medium"))+len(e.nodes("product", "no-room")) == 1
	})
	e.never("a failed node is used", 3*time.Second, func() bool {
		return len(e.nodes("research", "medium"))+len(e.nodes("product", "no-room")) > 1
	})
	e.health("r01-n000", "healthy")
	e.placed("research", "medium", 1)
	e.placed("product", "no-room", 1)
}

// Avoiding is not forbidding: with no other option, the gang uses the suspect
// node.
func TestSuspectNodeAsLastResort(t *testing.T) {
	e := start(t, 1, 2, map[string]any{"health": map[string]any{"avoidSuspectFrom": 16}})
	e.health("r00-n000", "suspect")
	time.Sleep(time.Second)
	e.create(gang("large", 2, 8))
	e.placed("research", "large", 2)
}

func TestRecoveredPriority(t *testing.T) {
	first := func(t *testing.T, enabled bool) string {
		e := start(t, 1, 1, map[string]any{"health": map[string]any{"recoveredPriority": enabled}})
		e.create(gang("occupy", 1, 8))
		e.placed("research", "occupy", 1)
		// Rejected gangs only retry after their backoff. The hole opens right
		// after the recreated one is rejected: without priority, the others
		// are due earlier.
		waiting := []string{"recreated"}
		for _, name := range []string{"before-0", "before-1", "before-2", "before-3"} {
			waiting = append(waiting, name)
			e.create(in(gang(name, 1, 8), "product"))
			time.Sleep(500 * time.Millisecond)
		}
		j := in(gang("recreated", 1, 8), "product")
		j.Annotations = map[string]string{recovered: time.Now().UTC().Format(time.RFC3339)}
		e.create(j)
		time.Sleep(300 * time.Millisecond)
		e.must(e.DeleteJob(e.ctx, "research", "occupy"))
		who := ""
		e.eventually("one enters", func() bool {
			for _, name := range waiting {
				if len(e.nodes("product", name)) == 1 {
					who = name
				}
			}
			return who != ""
		})
		return who
	}
	t.Run("disabled", func(t *testing.T) {
		for range 3 {
			if who := first(t, false); who == "recreated" {
				t.Errorf("%s entered", who)
			}
		}
	})
	t.Run("enabled", func(t *testing.T) {
		for range 3 {
			if who := first(t, true); who != "recreated" {
				t.Errorf("%s entered", who)
			}
		}
	})
}

// The published policy only lets the repair controller set the annotation.
func TestAnnotationPolicy(t *testing.T) {
	e := start(t, 1, 1, nil)
	raw, err := os.ReadFile(root + "config/policies/recovered-annotation.yaml")
	e.must(err)
	docs := bytes.Split(raw, []byte("\n---\n"))
	var policy admissionv1.ValidatingAdmissionPolicy
	var binding admissionv1.ValidatingAdmissionPolicyBinding
	e.must(yaml.UnmarshalStrict(docs[0], &policy))
	e.must(yaml.UnmarshalStrict(docs[1], &binding))
	api := e.AdmissionregistrationV1()
	t.Cleanup(func() {
		api.ValidatingAdmissionPolicyBindings().Delete(context.Background(), binding.Name, metav1.DeleteOptions{})
		api.ValidatingAdmissionPolicies().Delete(context.Background(), policy.Name, metav1.DeleteOptions{})
	})
	_, err = api.ValidatingAdmissionPolicies().Create(e.ctx, &policy, metav1.CreateOptions{})
	e.must(err)
	_, err = api.ValidatingAdmissionPolicyBindings().Create(e.ctx, &binding, metav1.CreateOptions{})
	e.must(err)

	create := func(c kubernetes.Interface, name string, annotations map[string]string) error {
		_, err := c.SchedulingV1beta1().PodGroups("research").Create(e.ctx, &schedulingv1beta1.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: annotations},
			Spec: schedulingv1beta1.PodGroupSpec{SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
				Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: 1},
			}},
		}, metav1.CreateOptions{})
		return err
	}
	mark := map[string]string{recovered: time.Now().UTC().Format(time.RFC3339)}
	// The policy takes a moment to come into effect.
	e.eventually("an ordinary user cannot set it", func() bool {
		return apierrors.IsInvalid(create(e, "intruder-"+time.Now().Format("150405.000"), mark))
	})
	e.must(create(e, "normal", map[string]string{"another": "x"}))
	patch := []byte(`{"metadata":{"annotations":{"` + recovered + `":"2026-01-01T00:00:00Z"}}}`)
	if _, err := e.SchedulingV1beta1().PodGroups("research").Patch(e.ctx, "normal", types.MergePatchType, patch, metav1.PatchOptions{}); !apierrors.IsInvalid(err) {
		t.Errorf("it could be added later: %v", err)
	}

	cfg, err := clientcmd.BuildConfigFromFlags("", root+".kwok/kubeconfig")
	e.must(err)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:gpumend-system:gpumend-operator", Groups: []string{"system:masters"}}
	repair, err := kubernetes.NewForConfig(cfg)
	e.must(err)
	e.must(create(repair, "recreated", mark))
}
