package harness

import (
	"context"
	"os"
	"path/filepath"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	kaiGroups       = schema.GroupVersionResource{Group: "scheduling.run.ai", Version: "v2alpha2", Resource: "podgroups"}
	kaiBindRequests = schema.GroupVersionResource{Group: "scheduling.run.ai", Version: "v1alpha2", Resource: "bindrequests"}
)

// StartKAI starts KAI without its operator or webhooks: scheduler, binder, and
// the PodGroup and queue controllers. conf is a file of config/kai.
func (c *Cluster) StartKAI(ctx context.Context, root, dir, conf string) (*Scheduler, error) {
	c.System = KAI
	s, err := newScheduler(dir)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*Scheduler, error) {
		s.Stop()
		return nil, err
	}
	if err := c.applyQueues(ctx, filepath.Join(root, "config/kai/queues.yaml")); err != nil {
		return fail(err)
	}
	if err := c.exportKubeconfig(); err != nil {
		return fail(err)
	}
	limits := []string{"--qps=5000", "--burst=5000"}
	run := func(name string, args ...string) error {
		return s.start(filepath.Join(root, "bin", name), append(args, limits...)...)
	}
	if err := run("kai-queuecontroller", "--enable-webhook=false", "--metrics-listen-address=0"); err != nil {
		return fail(err)
	}
	if err := run("kai-podgroupcontroller", "--enable-podgroup-webhook=false", "--metrics-bind-address=0", "--health-probe-bind-address=0"); err != nil {
		return fail(err)
	}
	if err := run("kai-binder", "--metrics-bind-address=0", "--health-probe-bind-address=0", "--max-concurrent-reconciles=100"); err != nil {
		return fail(err)
	}
	if err := run("kai-scheduler", "--scheduler-conf", filepath.Join(root, "config/kai", conf),
		"--listen-address=127.0.0.1:18090", "--plugin-server-port=18091", "--schedule-period=1s"); err != nil {
		return fail(err)
	}
	return s, nil
}

// exportKubeconfig passes it through the environment to systems that have no
// flag for it.
func (c *Cluster) exportKubeconfig() error {
	path, err := filepath.Abs(c.Kubeconfig)
	if err != nil {
		return err
	}
	return os.Setenv("KUBECONFIG", path)
}

func (c *Cluster) createKAIGroup(ctx context.Context, j Job) error {
	spec := map[string]any{"minMember": int64(j.Pods), "queue": j.Namespace}
	if j.Pods > 1 {
		level := "preferredTopologyLevel"
		if j.SameRack {
			level = "requiredTopologyLevel"
		}
		spec["topologyConstraint"] = map[string]any{"topology": "racks", level: RackLabel}
	}
	if j.PriorityClass != "" {
		spec["priorityClassName"] = j.PriorityClass
	}
	_, err := c.dynamic.Resource(kaiGroups).Namespace(j.Namespace).Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "scheduling.run.ai/v2alpha2", "kind": "PodGroup",
		"metadata": map[string]any{"name": j.Name},
		"spec":     spec,
	}}, metav1.CreateOptions{})
	return err
}

func kaiPod(pod *v1.Pod, j Job) {
	pod.Spec.SchedulerName = "kai-scheduler"
	pod.Labels["kai.scheduler/queue"] = j.Namespace
	pod.Annotations = map[string]string{"pod-group-name": j.Name}
}
