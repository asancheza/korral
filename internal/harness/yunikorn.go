package harness

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"

	v1 "k8s.io/api/core/v1"
)

const (
	// YuniKornHard conserva el gang siempre; 900 s es el plazo de fábrica.
	YuniKornHard = "placeholderTimeoutInSeconds=900 gangSchedulingStyle=Hard"
	// YuniKornSoft suelta los placeholders a los 20 s y coloca los pods sueltos.
	YuniKornSoft = "placeholderTimeoutInSeconds=20 gangSchedulingStyle=Soft"
)

// StartYuniKorn arranca el scheduler de YuniKorn sin su admission controller:
// los pods ya llevan el scheduler, la aplicación y la cola. interval es la pausa
// entre pasadas de su shim y gangPolicy, sus schedulingPolicyParameters.
func (c *Cluster) StartYuniKorn(ctx context.Context, root, dir, interval, gangPolicy string) (*Scheduler, error) {
	c.System, c.GangPolicy = YuniKorn, gangPolicy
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
func yunikornPod(pod *v1.Pod, j Job, gangPolicy string) error {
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
		"yunikorn.apache.org/schedulingPolicyParameters": gangPolicy,
	}
	return nil
}
