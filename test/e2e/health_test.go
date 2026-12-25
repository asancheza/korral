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

func TestSaludDeNodos(t *testing.T) {
	e := start(t, 2, 2, map[string]any{"health": map[string]any{"avoidSuspectFrom": 16}})
	e.health("r00-n000", "suspect")
	e.health("r01-n000", "failed")
	time.Sleep(time.Second)

	// Quedan sanos un nodo por rack: el gang prefiere partirse a usar el sospechoso.
	e.create(gang("grande", 2, 8))
	e.placed("research", "grande", 2)
	got := e.nodes("research", "grande")
	slices.Sort(got)
	if !slices.Equal(got, []string{"r00-n001", "r01-n001"}) {
		t.Errorf("colocado en %v", got)
	}

	// Uno pequeño sí usa el sospechoso, y nadie el averiado aunque no lleve taint.
	e.create(gang("mediano", 1, 8), in(gang("sin-sitio", 1, 8), "product"))
	e.eventually("el sospechoso se usa", func() bool {
		return len(e.nodes("research", "mediano"))+len(e.nodes("product", "sin-sitio")) == 1
	})
	e.never("se usa un nodo averiado", 3*time.Second, func() bool {
		return len(e.nodes("research", "mediano"))+len(e.nodes("product", "sin-sitio")) > 1
	})
	e.health("r01-n000", "healthy")
	e.placed("research", "mediano", 1)
	e.placed("product", "sin-sitio", 1)
}

// Evitar no es prohibir: sin otra opción, el gang usa el nodo sospechoso.
func TestSospechosoSiNoHayOtro(t *testing.T) {
	e := start(t, 1, 2, map[string]any{"health": map[string]any{"avoidSuspectFrom": 16}})
	e.health("r00-n000", "suspect")
	time.Sleep(time.Second)
	e.create(gang("grande", 2, 8))
	e.placed("research", "grande", 2)
}

func TestPrioridadPorAveria(t *testing.T) {
	first := func(t *testing.T, enabled bool) string {
		e := start(t, 1, 1, map[string]any{"health": map[string]any{"recoveredPriority": enabled}})
		e.create(gang("ocupa", 1, 8))
		e.placed("research", "ocupa", 1)
		// Los gangs rechazados solo reintentan por backoff. El hueco se abre recién
		// rechazado el recreado: sin prioridad, a los otros les toca antes.
		waiting := []string{"recreado"}
		for _, name := range []string{"antes-0", "antes-1", "antes-2", "antes-3"} {
			waiting = append(waiting, name)
			e.create(in(gang(name, 1, 8), "product"))
			time.Sleep(500 * time.Millisecond)
		}
		j := in(gang("recreado", 1, 8), "product")
		j.Annotations = map[string]string{recovered: time.Now().UTC().Format(time.RFC3339)}
		e.create(j)
		time.Sleep(300 * time.Millisecond)
		e.must(e.DeleteJob(e.ctx, "research", "ocupa"))
		who := ""
		e.eventually("entra uno", func() bool {
			for _, name := range waiting {
				if len(e.nodes("product", name)) == 1 {
					who = name
				}
			}
			return who != ""
		})
		return who
	}
	t.Run("desactivada", func(t *testing.T) {
		for range 3 {
			if who := first(t, false); who == "recreado" {
				t.Errorf("entró %s", who)
			}
		}
	})
	t.Run("activada", func(t *testing.T) {
		for range 3 {
			if who := first(t, true); who != "recreado" {
				t.Errorf("entró %s", who)
			}
		}
	})
}

// La política publicada solo deja la anotación al controlador de reparaciones.
func TestPoliticaDeAnotacion(t *testing.T) {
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
	// La política tarda un momento en entrar en vigor.
	e.eventually("un usuario cualquiera no puede ponerla", func() bool {
		return apierrors.IsInvalid(create(e, "intruso-"+time.Now().Format("150405.000"), mark))
	})
	e.must(create(e, "normal", map[string]string{"otra": "x"}))
	patch := []byte(`{"metadata":{"annotations":{"` + recovered + `":"2026-01-01T00:00:00Z"}}}`)
	if _, err := e.SchedulingV1beta1().PodGroups("research").Patch(e.ctx, "normal", types.MergePatchType, patch, metav1.PatchOptions{}); !apierrors.IsInvalid(err) {
		t.Errorf("se pudo añadir después: %v", err)
	}

	cfg, err := clientcmd.BuildConfigFromFlags("", root+".kwok/kubeconfig")
	e.must(err)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:gpumend:gpumend", Groups: []string{"system:masters"}}
	repair, err := kubernetes.NewForConfig(cfg)
	e.must(err)
	e.must(create(repair, "recreado", mark))
}
