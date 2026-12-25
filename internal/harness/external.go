package harness

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
)

const (
	poolLabel = "gpu-scheduler/pool"

	kueueQueue    = "kueue.x-k8s.io/queue-name"
	kueueGroup    = "kueue.x-k8s.io/pod-group-name"
	kueueCount    = "kueue.x-k8s.io/pod-group-total-count"
	kueueRequired = "kueue.x-k8s.io/podset-required-topology"
	kueuePrefer   = "kueue.x-k8s.io/podset-preferred-topology"

	kueueWebhooks = ".kwok/compare/kueue-webhooks.yaml"
	kueueHealth   = "http://127.0.0.1:18081/readyz"
)

var (
	kueueWorkloads = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "workloads"}
	kueueQueues    = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "clusterqueues"}
	volcanoGroups  = schema.GroupVersionResource{Group: "scheduling.volcano.sh", Version: "v1beta1", Resource: "podgroups"}
	hyperNodes     = schema.GroupVersionResource{Group: "topology.volcano.sh", Version: "v1alpha1", Resource: "hypernodes"}

	noFinalizers = []byte(`{"metadata":{"finalizers":null}}`)
)

// resetExternal quita lo que dejan los otros sistemas. Los webhooks van primero:
// sin Kueue en marcha bloquearían la creación de pods.
func (c *Cluster) resetExternal(ctx context.Context) error {
	const name = "kueue-mutating-webhook-configuration"
	admission := c.AdmissionregistrationV1()
	if err := admission.MutatingWebhookConfigurations().Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err := admission.ValidatingWebhookConfigurations().Delete(ctx, "kueue-validating-webhook-configuration", metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for _, ns := range Namespaces {
		for _, r := range []schema.GroupVersionResource{kueueWorkloads, volcanoGroups, kaiGroups, kaiBindRequests} {
			if err := c.purge(ctx, r, ns); err != nil {
				return err
			}
		}
	}
	return c.purge(ctx, hyperNodes, "")
}

// purge borra todos los objetos de un tipo. No falla si el CRD no está.
func (c *Cluster) purge(ctx context.Context, r schema.GroupVersionResource, ns string) error {
	objs := c.dynamic.Resource(r).Namespace(ns)
	err := objs.DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
		left, err := objs.List(ctx, metav1.ListOptions{})
		if err != nil {
			return false, err
		}
		for _, o := range left.Items {
			if len(o.GetFinalizers()) > 0 {
				if _, err := objs.Patch(ctx, o.GetName(), types.MergePatchType, noFinalizers, metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
					return false, err
				}
			}
		}
		return len(left.Items) == 0, nil
	})
}

func (c *Cluster) apply(ctx context.Context, manifest []byte) error {
	cmd := exec.CommandContext(ctx, "kubectl", "--kubeconfig", c.Kubeconfig, "apply", "--server-side", "--force-conflicts", "-f", "-")
	cmd.Stdin = bytes.NewReader(manifest)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("kubectl apply: %w: %s", err, out)
	}
	return nil
}

func gpuCapacity(nodes *v1.NodeList) (gpus, cpus int64) {
	for _, n := range nodes.Items {
		gpus += n.Status.Allocatable.Name(GPU, "").Value()
		cpus += n.Status.Allocatable.Cpu().Value()
	}
	return gpus, cpus
}

// applyQueues aplica un manifiesto con la mitad del clúster en ${GPUS} y ${CPUS}.
func (c *Cluster) applyQueues(ctx context.Context, path string, replace ...string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	nodes, err := c.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	gpus, cpus := gpuCapacity(nodes)
	teams := int64(len(Namespaces))
	replace = append(replace, "${GPUS}", strconv.FormatInt(gpus/teams, 10), "${CPUS}", strconv.FormatInt(cpus/teams, 10))
	return c.apply(ctx, []byte(strings.NewReplacer(replace...).Replace(string(raw))))
}

// StartKueue arranca Kueue y un kube-scheduler con bin packing. Con hold, las
// colas no admiten nada hasta llamar a ReleaseKueue.
func (c *Cluster) StartKueue(ctx context.Context, root, dir string, hold bool) (*Scheduler, error) {
	c.System = Kueue
	s, err := newScheduler(dir)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*Scheduler, error) {
		s.Stop()
		return nil, err
	}
	certs, err := filepath.Abs(filepath.Join(root, ".kwok/certs"))
	if err != nil {
		return fail(err)
	}
	os.Setenv("KUEUE_CERTS", certs)
	config := filepath.Join(dir, "kueue.yaml")
	if err := rewrite(filepath.Join(root, "config/kueue/manager.yaml"), config, func(cfg map[string]any) {
		cfg["webhook"].(map[string]any)["certDir"] = certs
	}); err != nil {
		return fail(err)
	}
	if err := s.start(filepath.Join(root, "bin/kueue"), "--config", config, "--kubeconfig", c.Kubeconfig, "--zap-log-level=1"); err != nil {
		return fail(err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, time.Minute, true, func(ctx context.Context) (bool, error) {
		if !s.Alive() {
			return false, fmt.Errorf("kueue terminó al arrancar; ver %s", dir)
		}
		resp, err := http.Get(kueueHealth)
		if err != nil {
			return false, nil
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK, nil
	}); err != nil {
		return fail(err)
	}
	hooks, err := os.ReadFile(filepath.Join(root, kueueWebhooks))
	if err != nil {
		return fail(fmt.Errorf("falta hack/compare.sh install: %w", err))
	}
	if err := c.apply(ctx, hooks); err != nil {
		return fail(err)
	}
	policy := "None"
	if hold {
		policy = "Hold"
	}
	if err := c.applyQueues(ctx, filepath.Join(root, "config/kueue/queues.yaml"), "${STOP_POLICY}", policy); err != nil {
		return fail(err)
	}
	if !hold {
		if err := c.waitKueueQueues(ctx); err != nil {
			return fail(err)
		}
	}
	if err := c.startKubeScheduler(s, filepath.Join(root, "bin/gpu-scheduler"), filepath.Join(root, "config/packed.yaml"), dir, "", nil); err != nil {
		return fail(err)
	}
	return s, nil
}

// WaitKueueWorkloads espera a que Kueue haya registrado n trabajos.
func (c *Cluster) WaitKueueWorkloads(ctx context.Context, n int) error {
	return wait.PollUntilContextTimeout(ctx, time.Second, 10*time.Minute, true, func(ctx context.Context) (bool, error) {
		seen := 0
		for _, ns := range Namespaces {
			l, err := c.dynamic.Resource(kueueWorkloads).Namespace(ns).List(ctx, metav1.ListOptions{ResourceVersion: "0"})
			if err != nil {
				return false, err
			}
			seen += len(l.Items)
		}
		return seen == n, nil
	})
}

// ReleaseKueue abre las colas que se arrancaron retenidas.
func (c *Cluster) ReleaseKueue(ctx context.Context) error {
	for _, q := range Namespaces {
		if _, err := c.dynamic.Resource(kueueQueues).Patch(ctx, q, types.MergePatchType, []byte(`{"spec":{"stopPolicy":"None"}}`), metav1.PatchOptions{}); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cluster) waitKueueQueues(ctx context.Context) error {
	return wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		for _, q := range Namespaces {
			cq, err := c.dynamic.Resource(kueueQueues).Get(ctx, q, metav1.GetOptions{})
			if err != nil {
				return false, err
			}
			conds, _, _ := unstructured.NestedSlice(cq.Object, "status", "conditions")
			active := false
			for _, cond := range conds {
				m := cond.(map[string]any)
				active = active || m["type"] == "Active" && m["status"] == "True" && m["observedGeneration"] == cq.GetGeneration()
			}
			if !active {
				return false, nil
			}
		}
		return true, nil
	})
}

// StartVolcano arranca el scheduler y los controladores de Volcano, y declara
// cada rack como un HyperNode.
func (c *Cluster) StartVolcano(ctx context.Context, root, dir, conf string) (*Scheduler, error) {
	c.System = Volcano
	s, err := newScheduler(dir)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*Scheduler, error) {
		s.Stop()
		return nil, err
	}
	queues, err := os.ReadFile(filepath.Join(root, "config/volcano/queues.yaml"))
	if err != nil {
		return fail(err)
	}
	nodes, err := c.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return fail(err)
	}
	if err := c.apply(ctx, queues); err != nil {
		return fail(err)
	}
	if err := c.createHyperNodes(ctx, nodes); err != nil {
		return fail(err)
	}
	common := []string{"--kubeconfig", c.Kubeconfig, "--leader-elect=false", "--kube-api-qps=5000", "--kube-api-burst=5000", "--logtostderr"}
	if err := s.start(filepath.Join(root, "bin/vc-controller-manager"),
		append(common[:len(common):len(common)], "--controllers=*,-sharding-controller,-job-controller")...); err != nil {
		return fail(err)
	}
	if err := s.start(filepath.Join(root, "bin/vc-scheduler"), append(common, "--scheduler-conf", filepath.Join(root, "config/volcano", conf))...); err != nil {
		return fail(err)
	}
	return s, nil
}

// createHyperNodes crea un HyperNode de nivel 1 por rack y uno de nivel 2 con
// todos ellos.
func (c *Cluster) createHyperNodes(ctx context.Context, nodes *v1.NodeList) error {
	create := func(name string, tier int64, members []any) error {
		_, err := c.dynamic.Resource(hyperNodes).Create(ctx, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "topology.volcano.sh/v1alpha1", "kind": "HyperNode",
			"metadata": map[string]any{"name": name},
			"spec":     map[string]any{"tier": tier, "members": members},
		}}, metav1.CreateOptions{})
		return err
	}
	var racks []any
	seen := map[string]bool{}
	for _, n := range nodes.Items {
		rack := n.Labels[RackLabel]
		if seen[rack] {
			continue
		}
		seen[rack] = true
		if err := create(rack, 1, []any{map[string]any{"type": "Node", "selector": map[string]any{
			"labelMatch": map[string]any{"matchLabels": map[string]any{RackLabel: rack}},
		}}}); err != nil {
			return err
		}
		racks = append(racks, map[string]any{"type": "HyperNode", "selector": map[string]any{"exactMatch": map[string]any{"name": rack}}})
	}
	return create("cluster", 2, racks)
}

// finishPods marca los pods como terminados, igual que haría el kubelet: Kueue no
// libera la cuota de un gang borrado mientras sus pods parezcan en marcha.
func (c *Cluster) finishPods(ctx context.Context, ns, job string) error {
	pods, err := c.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: JobLabel + "=" + job, ResourceVersion: "0"})
	if err != nil {
		return err
	}
	for _, p := range pods.Items {
		_, err := c.CoreV1().Pods(ns).Patch(ctx, p.Name, types.MergePatchType, []byte(`{"status":{"phase":"Succeeded"}}`), metav1.PatchOptions{}, "status")
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func kueuePod(pod *v1.Pod, j Job) {
	pod.Labels[kueueQueue] = "team"
	if j.Pods == 1 {
		return
	}
	pod.Labels[kueueGroup] = j.Name
	topology := kueuePrefer
	if j.SameRack {
		topology = kueueRequired
	}
	pod.Annotations = map[string]string{kueueCount: strconv.Itoa(j.Pods), topology: RackLabel}
}

func (c *Cluster) createVolcanoGroup(ctx context.Context, j Job) error {
	topology := map[string]any{"mode": "soft"}
	if j.SameRack {
		topology = map[string]any{"mode": "hard", "highestTierAllowed": int64(1)}
	}
	spec := map[string]any{
		"minMember": int64(j.Pods), "queue": j.Namespace,
		"minResources":    map[string]any{string(GPU): strconv.FormatInt(int64(j.Pods)*j.GPUs, 10), "cpu": strconv.Itoa(j.Pods)},
		"networkTopology": topology,
	}
	if j.PriorityClass != "" {
		spec["priorityClassName"] = j.PriorityClass
	}
	_, err := c.dynamic.Resource(volcanoGroups).Namespace(j.Namespace).Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "scheduling.volcano.sh/v1beta1", "kind": "PodGroup",
		"metadata": map[string]any{"name": j.Name},
		"spec":     spec,
	}}, metav1.CreateOptions{})
	return err
}

func volcanoPod(pod *v1.Pod, j Job) {
	pod.Spec.SchedulerName = "volcano"
	pod.Annotations = map[string]string{"scheduling.k8s.io/group-name": j.Name}
}
