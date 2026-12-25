// Package harness contiene lo común a los tests e2e y al benchmark: nodos
// simulados, trabajos y el proceso del scheduler.
package harness

import (
	"context"
	"fmt"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	v1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/yaml"
)

const (
	GPU       v1.ResourceName = "nvidia.com/gpu"
	RackLabel                 = "topology.kubernetes.io/rack"
	JobLabel                  = "gpu-scheduler/job"
	Gates                     = "GenericWorkload=true,TopologyAwareWorkloadScheduling=true"
)

var Namespaces = []string{"research", "product"}

// System es quien decide las colas y la colocación.
type System string

const (
	Native   System = ""
	Kueue    System = "kueue"
	Volcano  System = "volcano"
	KAI      System = "kai"
	YuniKorn System = "yunikorn"
)

type Cluster struct {
	kubernetes.Interface
	Kubeconfig string
	// System fija cómo se crean los trabajos; lo cambia el arranque de cada uno.
	System System
	// GangPolicy es el plazo y el estilo de los placeholders de YuniKorn.
	GangPolicy string
	dynamic    dynamic.Interface
}

func Connect(kubeconfig string) (*Cluster, error) {
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, err
	}
	cfg.QPS, cfg.Burst = 5000, 5000
	dyn, err := dynamic.NewForConfig(rest.CopyConfig(cfg))
	if err != nil {
		return nil, err
	}
	// Los protobuf ahorran la mayor parte de la CPU del cliente en la carga.
	cfg.ContentType = "application/vnd.kubernetes.protobuf"
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Cluster{Interface: cs, Kubeconfig: kubeconfig, dynamic: dyn}, nil
}

// Setup crea los namespaces y las prioridades, y vacía el clúster.
func (c *Cluster) Setup(ctx context.Context) error {
	for _, ns := range Namespaces {
		_, err := c.CoreV1().Namespaces().Create(ctx, &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
		if err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			_, err := c.CoreV1().ServiceAccounts(ns).Get(ctx, "default", metav1.GetOptions{})
			return err == nil, nil
		}); err != nil {
			return fmt.Errorf("ServiceAccount de %s: %w", ns, err)
		}
	}
	for name, value := range map[string]int32{"low": 10, "high": 1000} {
		_, err := c.SchedulingV1().PriorityClasses().Create(ctx, &schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: name}, Value: value,
		}, metav1.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	}
	return c.Reset(ctx)
}

// Reset borra trabajos y nodos, y espera a que desaparezcan.
func (c *Cluster) Reset(ctx context.Context) error {
	now := metav1.DeleteOptions{GracePeriodSeconds: new(int64)}
	if err := c.resetExternal(ctx); err != nil {
		return err
	}
	for _, ns := range Namespaces {
		if err := c.CoreV1().Pods(ns).DeleteCollection(ctx, now, metav1.ListOptions{}); err != nil {
			return err
		}
		if err := c.SchedulingV1beta1().PodGroups(ns).DeleteCollection(ctx, now, metav1.ListOptions{}); err != nil {
			return err
		}
	}
	if err := c.CoreV1().Nodes().DeleteCollection(ctx, now, metav1.ListOptions{}); err != nil {
		return err
	}
	return wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
		nodes, err := c.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		if err != nil || len(nodes.Items) > 0 {
			return false, err
		}
		for _, ns := range Namespaces {
			pods, err := c.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
			if err != nil {
				return false, err
			}
			for _, p := range pods.Items {
				// Kueue ya no corre y no quitará los suyos.
				if len(p.Finalizers) > 0 {
					if _, err := c.CoreV1().Pods(ns).Patch(ctx, p.Name, types.MergePatchType, noFinalizers, metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
						return false, err
					}
				}
			}
			if len(pods.Items) > 0 {
				return false, nil
			}
			groups, err := c.SchedulingV1beta1().PodGroups(ns).List(ctx, metav1.ListOptions{})
			if err != nil || len(groups.Items) > 0 {
				return false, err
			}
		}
		return true, nil
	})
}

func NodeName(rack, i int) string { return fmt.Sprintf("r%02d-n%03d", rack, i) }

func (c *Cluster) CreateNodes(ctx context.Context, racks, perRack int, gpus int64) error {
	var first error
	errs := make([]error, racks*perRack)
	workqueue.ParallelizeUntil(ctx, 32, len(errs), func(i int) {
		capacity := v1.ResourceList{
			v1.ResourceCPU:    resource.MustParse("128"),
			v1.ResourceMemory: resource.MustParse("1Ti"),
			v1.ResourcePods:   resource.MustParse("110"),
			GPU:               *resource.NewQuantity(gpus, resource.DecimalSI),
		}
		name := NodeName(i/perRack, i%perRack)
		_, errs[i] = c.CoreV1().Nodes().Create(ctx, &v1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: name,
				Labels: map[string]string{
					RackLabel:        fmt.Sprintf("r%02d", i/perRack),
					v1.LabelHostname: name,
					poolLabel:        "gpu",
				},
				Annotations: map[string]string{"kwok.x-k8s.io/node": "fake"},
			},
			Status: v1.NodeStatus{Capacity: capacity, Allocatable: capacity},
		}, metav1.CreateOptions{})
	})
	for _, err := range errs {
		if err != nil && first == nil {
			first = err
		}
	}
	if first != nil {
		return first
	}
	return wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
		nodes, err := c.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		if err != nil {
			return false, err
		}
		for _, n := range nodes.Items {
			ready := false
			for _, cond := range n.Status.Conditions {
				ready = ready || cond.Type == v1.NodeReady && cond.Status == v1.ConditionTrue
			}
			if !ready || len(n.Spec.Taints) > 0 {
				return false, nil
			}
		}
		return len(nodes.Items) == len(errs), nil
	})
}

// Job es un trabajo de entrenamiento: pods iguales que arrancan a la vez.
type Job struct {
	Name, Namespace string
	Pods            int
	GPUs            int64
	PriorityClass   string
	// Single crea pods sueltos, sin PodGroup.
	Single bool
	// SameRack exige un solo rack.
	SameRack bool
	// MaxDuration es la duración declarada; cero significa ninguna.
	MaxDuration time.Duration
	// Annotations van en los pods y en el PodGroup.
	Annotations map[string]string
}

func (c *Cluster) CreateJob(ctx context.Context, j Job) error {
	if c.System == Volcano {
		if err := c.createVolcanoGroup(ctx, j); err != nil {
			return err
		}
	}
	if c.System == KAI {
		if err := c.createKAIGroup(ctx, j); err != nil {
			return err
		}
	}
	if !j.Single && c.System == Native {
		pg := &schedulingv1beta1.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Name: j.Name, Namespace: j.Namespace, Annotations: j.Annotations},
			Spec: schedulingv1beta1.PodGroupSpec{
				PriorityClassName: j.PriorityClass,
				SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
					Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: int32(j.Pods)},
				},
			},
		}
		if j.SameRack {
			pg.Spec.SchedulingConstraints = &schedulingv1beta1.PodGroupSchedulingConstraints{
				Topology: []schedulingv1beta1.TopologyConstraint{{Key: RackLabel}},
			}
		}
		if _, err := c.SchedulingV1beta1().PodGroups(j.Namespace).Create(ctx, pg, metav1.CreateOptions{}); err != nil {
			return err
		}
	}
	errs := make([]error, j.Pods)
	workqueue.ParallelizeUntil(ctx, 16, j.Pods, func(i int) {
		requests := v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}
		if j.GPUs > 0 {
			requests[GPU] = *resource.NewQuantity(j.GPUs, resource.DecimalSI)
		}
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("%s-%d", j.Name, i), Namespace: j.Namespace,
				Labels:      map[string]string{JobLabel: j.Name},
				Annotations: maps.Clone(j.Annotations),
			},
			Spec: v1.PodSpec{
				PriorityClassName: j.PriorityClass,
				Containers: []v1.Container{{
					Name: "train", Image: "fake",
					Resources: v1.ResourceRequirements{Requests: requests, Limits: requests},
				}},
			},
		}
		if j.MaxDuration > 0 {
			seconds := int64(math.Ceil(j.MaxDuration.Seconds()))
			pod.Spec.ActiveDeadlineSeconds, pod.Spec.TerminationGracePeriodSeconds = &seconds, new(int64)
		}
		switch {
		case c.System == Kueue:
			kueuePod(pod, j)
		case c.System == Volcano:
			volcanoPod(pod, j)
		case c.System == KAI:
			kaiPod(pod, j)
		case c.System == YuniKorn:
			if errs[i] = yunikornPod(pod, j, c.GangPolicy); errs[i] != nil {
				return
			}
		case !j.Single:
			pod.Spec.SchedulingGroup = &v1.PodSchedulingGroup{PodGroupName: &j.Name}
		}
		_, errs[i] = c.CoreV1().Pods(j.Namespace).Create(ctx, pod, metav1.CreateOptions{})
	})
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *Cluster) DeleteJob(ctx context.Context, namespace, name string) error {
	now := metav1.DeleteOptions{GracePeriodSeconds: new(int64)}
	if c.System == Kueue {
		if err := c.finishPods(ctx, namespace, name); err != nil {
			return err
		}
	}
	err := c.CoreV1().Pods(namespace).DeleteCollection(ctx, now, metav1.ListOptions{LabelSelector: JobLabel + "=" + name})
	if err != nil {
		return err
	}
	switch c.System {
	case Kueue, YuniKorn: // Kueue borra el Workload al desaparecer los pods; YuniKorn no crea objetos.
		return nil
	case KAI:
		err = c.dynamic.Resource(kaiGroups).Namespace(namespace).Delete(ctx, name, now)
	case Volcano:
		err = c.dynamic.Resource(volcanoGroups).Namespace(namespace).Delete(ctx, name, now)
	default:
		err = c.SchedulingV1beta1().PodGroups(namespace).Delete(ctx, name, now)
	}
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// Scheduler son los procesos de una variante: uno con kube-scheduler o
// YuniKorn, y varios con el resto. Corren en el host.
type Scheduler struct {
	procs []*process
	log   *os.File
	// Started es cuándo arrancó el último proceso, el que coloca los pods.
	Started time.Time
}

type process struct {
	cmd  *exec.Cmd
	done chan struct{}
}

func newScheduler(dir string) (*Scheduler, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	log, err := os.OpenFile(filepath.Join(dir, "scheduler.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &Scheduler{log: log}, nil
}

func (s *Scheduler) start(bin string, args ...string) error {
	p := &process{cmd: exec.Command(bin, args...), done: make(chan struct{})}
	p.cmd.Stdout, p.cmd.Stderr = s.log, s.log
	s.Started = time.Now()
	if err := p.cmd.Start(); err != nil {
		return err
	}
	go func() {
		p.cmd.Wait()
		close(p.done)
	}()
	s.procs = append(s.procs, p)
	return nil
}

// StartScheduler arranca bin con la configuración base. args se superponen a
// los del plugin; gates vacío equivale a un kube-scheduler de fábrica.
func (c *Cluster) StartScheduler(bin, base, dir, gates string, args map[string]any) (*Scheduler, error) {
	c.System = Native
	s, err := newScheduler(dir)
	if err != nil {
		return nil, err
	}
	if err := c.startKubeScheduler(s, bin, base, dir, gates, args); err != nil {
		s.Stop()
		return nil, err
	}
	return s, nil
}

func (c *Cluster) startKubeScheduler(s *Scheduler, bin, base, dir, gates string, args map[string]any) error {
	kubeconfig, err := filepath.Abs(c.Kubeconfig)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, "scheduler.yaml")
	err = rewrite(base, path, func(cfg map[string]any) {
		cfg["clientConnection"] = map[string]any{"kubeconfig": kubeconfig, "qps": 5000, "burst": 5000}
		// El benchmark comprime horas en segundos; con el máximo de fábrica (10 s)
		// mediríamos sobre todo el backoff. Es igual para todas las variantes.
		cfg["podInitialBackoffSeconds"], cfg["podMaxBackoffSeconds"] = 1, 1
		if args != nil {
			profile := cfg["profiles"].([]any)[0].(map[string]any)
			target := profile["pluginConfig"].([]any)[0].(map[string]any)["args"].(map[string]any)
			for k, v := range args {
				target[k] = v
			}
		}
	})
	if err != nil {
		return err
	}
	flags := []string{"--config", path, "--secure-port=0"}
	if gates != "" {
		flags = append(flags, "--feature-gates="+gates)
	}
	return s.start(bin, flags...)
}

// rewrite copia un YAML aplicándole un cambio.
func rewrite(from, to string, change func(map[string]any)) error {
	raw, err := os.ReadFile(from)
	if err != nil {
		return err
	}
	var cfg map[string]any
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return err
	}
	change(cfg)
	out, err := yaml.Marshal(cfg)
	if err != nil {
		return err
	}
	return os.WriteFile(to, out, 0o600)
}

// Alive indica si todos los procesos siguen en marcha.
func (s *Scheduler) Alive() bool {
	for _, p := range s.procs {
		if !p.alive() {
			return false
		}
	}
	return true
}

func (p *process) alive() bool {
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

// CPUTime es la CPU de todos los procesos. Solo se conoce cuando terminan.
func (s *Scheduler) CPUTime() time.Duration {
	var total time.Duration
	for _, p := range s.procs {
		<-p.done
		total += p.cmd.ProcessState.UserTime() + p.cmd.ProcessState.SystemTime()
	}
	return total
}

// Kill termina los procesos sin darles opción a limpiar, como una caída real.
func (s *Scheduler) Kill() { s.signal(syscall.SIGKILL) }
func (s *Scheduler) Stop() { s.signal(syscall.SIGTERM) }

func (s *Scheduler) signal(sig syscall.Signal) {
	for _, p := range s.procs {
		if p.alive() {
			p.cmd.Process.Signal(sig)
		}
	}
	for _, p := range s.procs {
		select {
		case <-p.done:
		case <-time.After(20 * time.Second):
			p.cmd.Process.Kill()
			<-p.done
		}
	}
	s.log.Close()
}
