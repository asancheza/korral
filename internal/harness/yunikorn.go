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
	// YuniKornHard always keeps the gang; 900 s is the default timeout.
	YuniKornHard = "placeholderTimeoutInSeconds=900 gangSchedulingStyle=Hard"
	// YuniKornSoft drops the placeholders after 20 s and places the pods one by
	// one.
	YuniKornSoft = "placeholderTimeoutInSeconds=20 gangSchedulingStyle=Soft"
)

// StartYuniKorn starts YuniKorn's scheduler without its admission controller:
// the pods already carry the scheduler, the application, and the queue. interval
// is the pause between passes of its shim, and gangPolicy its
// schedulingPolicyParameters.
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

// yunikornPod declares the gang in the annotations. YuniKorn creates a
// placeholder per member, without JobLabel, and the real pods replace them once
// they are all placed.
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
