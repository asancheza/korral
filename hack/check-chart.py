#!/usr/bin/env python3
"""Checks that the chart matches config/plugin.yaml and the metrics in the code."""
import pathlib
import re
import subprocess

import yaml

root = pathlib.Path(__file__).resolve().parent.parent
chart = root / "charts/korral"


def render(*args):
    out = subprocess.run(["helm", "template", "korral", chart, "-n", "korral",
                          "--kube-version", "1.37.0", *args],
                         check=True, capture_output=True, text=True).stdout
    return [d for d in yaml.safe_load_all(out) if d]


docs = render()
config = next(d for d in docs if d["kind"] == "ConfigMap")
got = yaml.safe_load(config["data"]["config.yaml"])["profiles"][0]["plugins"]
want = yaml.safe_load((root / "config/plugin.yaml").read_text())["profiles"][0]["plugins"]
assert got == want, f"plugins differ from config/plugin.yaml:\n{got}\n{want}"

full = render("--set", "serviceMonitor.enabled=true,dashboard.enabled=true,pluginArgs.health.recoveredPriority=true")
kinds = {d["kind"] for d in full} - {d["kind"] for d in docs}
assert kinds == {"ServiceMonitor", "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"}, kinds

policy = next(d for d in full if d["kind"] == "ValidatingAdmissionPolicy")["spec"]
reference = next(yaml.safe_load_all((root / "config/policies/recovered-annotation.yaml").read_text()))["spec"]
assert policy == reference, "the policy differs from config/policies/recovered-annotation.yaml"

def evicts(docs):
    role = next(d for d in docs if d["kind"] == "ClusterRole" and d["metadata"]["name"] == "korral-korral")
    return any("pods/eviction" in r["resources"] for r in role["rules"])


assert not evicts(docs), "eviction is granted without compaction"
assert evicts(render("--set", "pluginArgs.compaction.maxMoves=1")), "compaction cannot evict"

code = "".join(p.read_text() for p in (root / "pkg").rglob("*.go"))
defined = set(re.findall(r'"(korral_\w+)"', code))
used = {re.sub(r"_(bucket|count|sum)$", "", m)
        for m in re.findall(r"korral_\w+", (chart / "dashboards/korral.json").read_text())}
assert used == defined, f"dashboard and code metrics differ: {used ^ defined}"
print("chart ok")
