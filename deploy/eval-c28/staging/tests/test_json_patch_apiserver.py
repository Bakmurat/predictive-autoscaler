"""KubectlApi.json_patch against a REAL kube-apiserver (apiserver.py): the preconditions imageroll.py relies on are
enforced by the server in the same request, and kubectl's refusal is classified as definitive. Without the envtest
binaries the test is skipped, unless C28_ENVTEST_REQUIRED=1 (CI), where it must run."""

import json
import subprocess

import pytest

import apiserver
import common_records as C
import execlib as X

pytestmark = apiserver.needed
OLD = "registry.example/c28-fixture@sha256:" + "1" * 64
NEW = "registry.example/c28-fixture@sha256:" + "2" * 64
PATH = "/apis/apps/v1/namespaces/default/deployments/t"


@pytest.fixture(scope="module")
def api(tmp_path_factory):
    server = apiserver.Server(tmp_path_factory.mktemp("apiserver"))
    try:
        server.start()
        yield C.KubectlApi(server.kubeconfig, run=lambda args, **kw: subprocess.run(args, env=server.env, **kw))
    finally:
        server.kill()


def _ops(d, rv=None, uid=None, name="fixture", old=OLD, mark="ir-1-abc/4/m"):
    return [{"op": "test", "path": "/metadata/uid", "value": uid or d["metadata"]["uid"]},
            {"op": "test", "path": "/metadata/resourceVersion", "value": rv or d["metadata"]["resourceVersion"]},
            {"op": "test", "path": "/spec/template/spec/containers/0/name", "value": name},
            {"op": "test", "path": "/spec/template/spec/containers/0/image", "value": old},
            {"op": "add", "path": "/metadata/annotations/c28.devkuban.com~1image-roll", "value": mark},
            {"op": "replace", "path": "/spec/template/spec/containers/0/image", "value": NEW}]


def test_the_api_server_enforces_the_patchs_preconditions(api):
    d = api.create("/apis/apps/v1/namespaces/default/deployments", {
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": "t", "namespace": "default", "annotations": {X.INTENT_ANNOTATION: "r/prepare/1"}},
        "spec": {"replicas": 1, "selector": {"matchLabels": {"a": "t"}},
                 "template": {"metadata": {"labels": {"a": "t"}},
                              "spec": {"containers": [{"name": "fixture", "image": OLD}]}}}})
    for wrong in (dict(uid="00000000-0000-4000-8000-000000000000"), dict(rv="1"), dict(name="other"), dict(old=NEW)):
        with pytest.raises(C.ApiError) as e:
            api.json_patch(PATH, _ops(d, **wrong))
        assert e.value.status == 422 and e.value.status in X.DEFINITIVE       # refused whole, and definitively
    assert api.get(PATH)["metadata"]["resourceVersion"] == d["metadata"]["resourceVersion"]
    with pytest.raises(C.NotFound):
        api.json_patch(PATH[:-1] + "nope", _ops(d))
    # the fencing write: it tests the original UID and resourceVersion and moves the resourceVersion...
    void = api.json_patch(PATH, _ops(d)[:2] + [{"op": "add", "value": "ir-1-abc/4/m",
                                               "path": "/metadata/annotations/c28.devkuban.com~1image-roll-void"}])
    assert void["metadata"]["uid"] == d["metadata"]["uid"]
    assert void["metadata"]["resourceVersion"] != d["metadata"]["resourceVersion"]
    assert void["metadata"]["generation"] == d["metadata"]["generation"] + 1  # an annotation raises the generation
    assert void["spec"] == d["spec"]                                           # ...and nothing else
    with pytest.raises(C.ApiError) as e:                                       # so the lost patch can never commit
        api.json_patch(PATH, _ops(d))
    assert e.value.status == 422
    out = api.json_patch(PATH, _ops(void))
    expected = json.loads(json.dumps(void["spec"]))
    expected["template"]["spec"]["containers"][0]["image"] = NEW
    assert out["spec"] == expected and out["metadata"]["uid"] == d["metadata"]["uid"]
    assert out["metadata"]["annotations"]["c28.devkuban.com/image-roll"] == "ir-1-abc/4/m"
    assert out["metadata"]["annotations"][X.INTENT_ANNOTATION] == "r/prepare/1"
    with pytest.raises(C.ApiError):                                            # the same request twice: refused
        api.json_patch(PATH, _ops(void))
