"""The three objects of an Active period (active/*.yaml): what they permit, and that the permission belongs to the time limit."""
import re
import subprocess
import time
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
    assert "(active/job.yaml)" in section and "(active/permission.yaml)" in section and "active/grant.sh KUBECONFIG CONTEXT 2027" in section
    assert f"kubectl -n demo delete rolebinding,job {NAME}" in section and "--cascade=orphan" in section


STUB = """#!/bin/bash
# kubectl for grant.sh: what is asked goes to calls; what is answered, and with which exit code, is in the files of the test
case " $* " in
  *" get rolebinding "*) n=others ;;
  *" get job "*) n=clock ;;
  *" create "*jsonpath*) n=job; cat > "$D/job.yaml" ;;
  *" create "*) n=permission; cat > "$D/permission.yaml" ;;
  *) n=unknown ;;
esac
echo "$n" >> "$D/calls"; [ "$n" = unknown ] && exit 9
now=$(date -u +%FT%TZ); [ ! -s "$D/$n.out" ] || sed "s/NOW/$now/" "$D/$n.out"; exit "$(cat "$D/$n.rc" 2> /dev/null || echo 0)"
"""


@pytest.fixture
def grant(tmp_path):
    """grant.sh for the next hour with a stub for kubectl. Returns exit code, the calls, and what was said."""
    for name, text in (("kubectl", STUB), ("sleep", "#!/bin/sh\nexit 0\n")):
        (tmp_path / name).write_text(text)
        (tmp_path / name).chmod(0o755)

    def run(seconds=3600, **answers):
        for k, v in {"job_out": UID, "clock_out": f"{UID} NOW {seconds}", **answers}.items():
            (tmp_path / k.replace("_", ".")).write_text(str(v))
        end = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 3600))
        p = subprocess.run(["bash", str(HERE / "active" / "grant.sh"), "/dev/null", "c", end], capture_output=True, text=True, timeout=60,
                           env={"PATH": f"{tmp_path}:/usr/bin:/bin", "D": str(tmp_path)})
        return p.returncode, (tmp_path / "calls").read_text().split(), p.stdout + p.stderr
    run.dir = tmp_path
    return run


def test_the_permission_is_made_last_and_belongs_to_this_job(grant):
    rc, calls, said = grant()
    assert (rc, calls) == (0, ["others", "job", "clock", "permission"]) and "the permission is there" in said and "NOT FINISHED" not in said
    job, = yaml.safe_load_all((grant.dir / "job.yaml").read_text())
    assert 3590 <= job["spec"]["activeDeadlineSeconds"] <= 3600
    made = list(yaml.safe_load_all((grant.dir / "permission.yaml").read_text()))
    assert [d["kind"] for d in made] == ["Role", "RoleBinding"] and all(d["metadata"]["ownerReferences"][0]["uid"] == UID for d in made)


@pytest.mark.parametrize("answers,last,text", [
    ({"others_out": "somebody "}, "others", "a RoleBinding names the Role pa-demo-active already: somebody"),
    ({"others_rc": 1}, "others", ""), ({"job_rc": 1}, "job", ""), ({"clock_rc": 1}, "clock", ""),
    ({"clock_out": f"{UID}  3600"}, "clock", "the time of the Job does not run"),
    ({"clock_out": f"{UID} NOW "}, "clock", "the time of the Job does not run"),
    ({"clock_out": f"{UID[::-1]} NOW 3600"}, "clock", "or it is another Job"),
    ({"seconds": 604800}, "clock", "s after 20"), ({"seconds": 60}, "clock", "the Job ends -3"),
    ({"job_out": ""}, "clock", "or it is another Job"),
    ({"permission_rc": 1}, "permission", ""),
])
def test_no_step_is_made_when_the_one_before_it_has_not_succeeded(grant, answers, last, text):
    rc, calls, said = grant(**answers)
    assert rc != 0 and calls[-1] == last and text in said and "the permission is there. It ends" not in said
    assert "the permission may be there. To take it away: kubectl --kubeconfig /dev/null --context c -n demo delete rolebinding,job " + NAME in said
