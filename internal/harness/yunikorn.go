package harness

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"

	v1 "k8s.io/api/core/v1"
)

// StartYuniKorn arranca el scheduler de YuniKorn sin su admission controller:
// los pods ya llevan el scheduler, la aplicación y la cola. interval es la pausa
// entre pasadas de su shim.
func (c *Cluster) StartYuniKorn(ctx context.Context, root, dir, interval string) (*Scheduler, error) {
	c.System = YuniKorn
	s, err := newScheduler(dir)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*Scheduler, error) {
		s.Stop()
		return nil, err
	}
	if err := c.applyQueues(ctx, filepath.Join(root, "config/yunikorn/config.yaml"), "${INTERVAL}", interval); err != nil {
		return fail(err)
	}
	if err := c.exportKubeconfig(); err != nil {
		return fail(err)
	}
	if err := os.Setenv("NAMESPACE", "yunikorn"); err != nil {
		return fail(err)
	}
	if err := s.start(filepath.Join(root, "bin/yunikorn")); err != nil {
		return fail(err)
	}
	return s, nil
}

// yunikornPod declara el gang en las anotaciones. YuniKorn crea un placeholder
// por miembro, sin JobLabel, y los pods de verdad los sustituyen cuando están
// todos colocados.
func yunikornPod(pod *v1.Pod, j Job) error {
	pod.Spec.SchedulerName = "yunikorn"
	pod.Labels["applicationId"] = j.Name
	pod.Labels["queue"] = "root." + j.Namespace
	if j.Pods == 1 {
		return nil
	}
	groups, err := json.Marshal([]map[string]any{{
		"name": "workers", "minMember": j.Pods,
		"minResource": map[string]string{"cpu": "1", string(GPU): strconv.FormatInt(j.GPUs, 10)},
	}})
	if err != nil {
		return err
	}
	pod.Annotations = map[string]string{
		"yunikorn.apache.org/task-group-name":            "workers",
		"yunikorn.apache.org/task-groups":                string(groups),
		"yunikorn.apache.org/schedulingPolicyParameters": "placeholderTimeoutInSeconds=900 gangSchedulingStyle=Hard",
	}
	return nil
}
