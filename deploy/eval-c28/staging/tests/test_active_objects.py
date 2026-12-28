"""The three objects of an Active period (active/*.yaml): what they permit, and that the permission belongs to the time limit."""
import re
from pathlib import Path

import pytest
import yaml

import permissions
import release

HERE = Path(__file__).resolve().parents[2]
UID, NAME = "11111111-2222-3333-4444-555555555555", release.PERMISSION


def objects(name, **values):
    text = (HERE / "active" / name).read_text()
    assert set(re.findall(r"@@(\w+)@@", text)) == set(values)
    for k, v in values.items():
        text = text.replace(f"@@{k}@@", str(v))
    return list(yaml.safe_load_all(text))


@pytest.fixture
def job():
    (doc,) = objects("job.yaml", SECONDS=3600, UNTIL="2027-01-09T00:25:00Z")
    return doc


@pytest.fixture
def permission():
    return {d["kind"]: d for d in objects("permission.yaml", UID=UID)}


def test_the_job_is_a_time_limit_and_nothing_else(job):
    s = job["spec"]
    assert (job["kind"], job["metadata"]["name"], job["metadata"]["namespace"]) == ("Job", NAME, "demo")
    assert (s["parallelism"], s["activeDeadlineSeconds"], s["ttlSecondsAfterFinished"], s["backoffLimit"]) == (0, 3600, 0, 0)
    assert not {"completions", "suspend", "podFailurePolicy", "managedBy"} & set(s) and job["metadata"]["annotations"]["until"] == "2027-01-09T00:25:00Z"
    pod = s["template"]["spec"]
    assert pod["automountServiceAccountToken"] is False and pod["restartPolicy"] == "Never" and len(pod["containers"]) == 1
    assert "delete rolebinding,job " + NAME in job["metadata"]["annotations"]["what"]


def test_the_permission_is_one_verb_on_the_scale_of_one_deployment_and_belongs_to_the_job(permission):
    role, binding = permission["Role"], permission["RoleBinding"]
    assert len(permission) == 2
    owner = [{"apiVersion": "batch/v1", "kind": "Job", "name": NAME, "uid": UID, "blockOwnerDeletion": True}]
    for d in (role, binding):
        assert (d["metadata"]["name"], d["metadata"]["namespace"], d["metadata"]["ownerReferences"]) == (NAME, "demo", owner)
    assert role["rules"] == [{"apiGroups": ["apps"], "resources": ["deployments/scale"], "resourceNames": ["c28-demo-pa-n"], "verbs": ["update"]}]
    assert binding["roleRef"] == {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": NAME}
    (subject,) = binding["subjects"]
    assert subject == {"kind": "ServiceAccount", "name": "pa-eval-predictive-autoscaler-operator", "namespace": "pa-eval-system"}


def test_the_proof_accepts_exactly_this_permission(permission):
    """What permissions.py asks of a grant is what the file makes; one verb more is refused."""
    role, binding = permission["Role"], permission["RoleBinding"]
    binding["metadata"]["uid"] = "b-1"
    sa, ns = "pa-eval-predictive-autoscaler-operator", "pa-eval-system"

    def reasons():
        got = {"answers": {"c28-demo-pa-n": {"update": "yes"}}, "rbac": [role, binding], "list_errors": [], "role": "operator", "cluster_uid": "c"}
        return permissions.exact_grant(got, ns, sa, "demo", ["c28-demo-pa-n", "c28-demo-pa-r"], "c28-demo-pa-n", NAME, "b-1", "c", [])["refused"]
    assert not [x for x in reasons() if NAME in x]
    role["rules"][0]["verbs"].append("patch")
    assert [x for x in reasons() if x.startswith(f"Role/demo/{NAME} does not hold exactly the one rule")]


def test_the_page_names_the_files_and_the_one_command_that_ends_it():
    page = (HERE / "README.md").read_text()
    section = page[page.index("## The Active period of one autoscaler"):]
    section = section[:section.index("\n## ", 5)]
    assert "(active/job.yaml)" in section and "(active/permission.yaml)" in section
    assert f"kubectl -n demo delete rolebinding,job {NAME}" in section and "--cascade=orphan" in section
