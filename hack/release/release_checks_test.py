#!/usr/bin/env python3
"""Fixtures for release_checks.py (run by scripts/verify.sh): registry 403/timeout, foreign same-name checks, failed
newest attempts, forks, empty digests, and image defaults masked by values. ReleaseWorkflow reads release.yml itself:
every image the chart can run goes through every step."""
import contextlib
import copy
import io
import json
import os
import re
import sys
import tempfile
import unittest

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, HERE)
import release_checks as rc  # noqa: E402

SHA, REPO = "a" * 40, "Bakmurat/predictive-autoscaler"


def run(suite, path, sha=SHA, repo=REPO, conclusion="success", attempt=1, created="2026-10-17T00:00:00Z", number=1,
        event="push", branch="main"):
    return {"id": suite, "check_suite_id": suite, "path": path, "head_sha": sha, "run_attempt": attempt,
            "head_repository": {"full_name": repo}, "status": "completed", "conclusion": conclusion,
            "created_at": created, "run_number": number, "event": event, "head_branch": branch}


def check(name, suite, sha=SHA, slug="github-actions", conclusion="success", started="2026-10-17T00:00:00Z", cid=1):
    return {"id": cid, "name": name, "head_sha": sha, "app": {"slug": slug}, "check_suite": {"id": suite},
            "status": "completed", "conclusion": conclusion, "started_at": started}


def green():
    checks, suites = [], {}
    for name, path in rc.REQUIRED_CHECKS.items():
        s = suites.setdefault(path, 100 + len(suites))
        checks.append(check(name, s))
    runs = [run(s, p) for p, s in suites.items()]
    return checks, runs


def check_names(path):
    """The names of the checks that a workflow file makes. A job with a matrix makes one for each cell: of one list, or of `include`."""
    with open(os.path.join(ROOT, path)) as fh:
        jobs = yaml.safe_load(fh)["jobs"]
    for job in jobs.values():
        matrix = job.get("strategy", {}).get("matrix", {})
        for cell in matrix.get("include") or [{k: v} for k, values in matrix.items() for v in values] or [{}]:
            yield re.sub(r"\$\{\{ matrix\.(\w+) \}\}", lambda m: str(cell[m[1]]), job["name"])


NOT_FOUND = '{"errors":[{"code":"MANIFEST_UNKNOWN","message":"manifest unknown"}]}'


class Lookup(unittest.TestCase):
    def test_authenticated_404_is_absent(self):
        self.assertEqual(rc.classify_http(404, NOT_FOUND), "absent")
        self.assertEqual(rc.classify_http(404, '{"errors":[{"code":"NAME_UNKNOWN"}]}'), "absent")

    def test_200_is_present(self):
        self.assertEqual(rc.classify_http(200, "{}"), "present")

    def test_other_statuses_are_never_absence(self):
        for status in (401, 403, 429, 500, 503):     # even with a MANIFEST_UNKNOWN body (Codex r3 reproduction)
            with self.assertRaises(RuntimeError, msg=status):
                rc.classify_http(status, NOT_FOUND)

    def test_unrecognised_404(self):
        for body in ("", "not json", '{"errors":[]}', '{"errors":[{"code":"DENIED"}]}',
                     '{"errors":[{"code":"MANIFEST_UNKNOWN"},{"code":"DENIED"}]}'):   # mixed codes fail closed
            with self.assertRaises(RuntimeError, msg=body):
                rc.classify_http(404, body)


class NoRedirect(unittest.TestCase):
    """Neither Basic nor Bearer credentials may follow a redirect (Codex r4), including to plain HTTP elsewhere."""
    def test_redirect_is_refused_and_the_target_never_sees_credentials(self):
        import http.server
        import threading
        seen = []

        class Target(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                seen.append(self.headers.get("Authorization"))
                self.send_response(200); self.end_headers(); self.wfile.write(b"{}")

            def log_message(self, *a):
                pass

        target = http.server.HTTPServer(("127.0.0.1", 0), Target)

        class Redirector(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(302)
                self.send_header("Location", f"http://127.0.0.1:{target.server_port}/stolen")
                self.end_headers()

            def log_message(self, *a):
                pass

        redirector = http.server.HTTPServer(("127.0.0.1", 0), Redirector)
        for srv in (target, redirector):
            threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            for auth in ("Basic dXNlcjpzZWNyZXQ=", "Bearer token-value"):
                with self.assertRaises(RuntimeError):
                    rc._get(f"http://127.0.0.1:{redirector.server_port}/token", {"Authorization": auth})
            self.assertEqual(seen, [])
        finally:
            for srv in (target, redirector):
                srv.shutdown()


class Ci(unittest.TestCase):
    def test_every_required_check_is_one_that_its_workflow_makes(self):
        # a name that no job has would refuse every release, and nobody would see it before the tag is there
        for path in set(rc.REQUIRED_CHECKS.values()):
            self.assertLessEqual({n for n, p in rc.REQUIRED_CHECKS.items() if p == path}, set(check_names(path)), path)

    def test_green(self):
        self.assertEqual(rc.check_ci(*green(), SHA, REPO), [])

    def test_missing_check(self):
        checks, runs = green()
        self.assertTrue(rc.check_ci(checks[1:], runs, SHA, REPO))

    def test_foreign_producer_with_the_same_name(self):
        checks, runs = green()
        checks.append(check(list(rc.REQUIRED_CHECKS)[0], 999, slug="some-other-app"))
        self.assertTrue(any("another producer" in p for p in rc.check_ci(checks, runs, SHA, REPO)))

    def test_wrong_workflow_file(self):
        checks, runs = green()
        runs = [dict(r, path=".github/workflows/evil.yml") if r["path"] == ".github/workflows/smoke.yml" else r for r in runs]
        self.assertTrue(any("smoke" in p for p in rc.check_ci(checks, runs, SHA, REPO)))

    def test_fork_run(self):
        checks, runs = green()
        runs = [dict(r, head_repository={"full_name": "someone/fork"}) for r in runs]
        self.assertTrue(rc.check_ci(checks, runs, SHA, REPO))

    def test_another_commit(self):
        checks, runs = green()
        checks = [dict(c, head_sha="b" * 40) for c in checks]
        self.assertTrue(rc.check_ci(checks, runs, SHA, REPO))

    def test_wrong_event_or_branch(self):
        for kw in ({"event": "pull_request"}, {"branch": "product/x"}, {"event": "workflow_dispatch"}):
            checks, runs = green()
            runs = [dict(r, **({"event": kw["event"]} if "event" in kw else {"head_branch": kw["branch"]})) for r in runs]
            self.assertTrue(rc.check_ci(checks, runs, SHA, REPO), kw)

    def test_older_successful_run_with_a_higher_attempt_does_not_win(self):
        # Codex r3 reproduction: an older run at attempt 3 succeeded, a newer run at attempt 1 failed
        checks, runs = green()
        ci = ".github/workflows/ci.yml"
        runs = [r for r in runs if r["path"] != ci]
        runs.append(run(300, ci, attempt=3, created="2026-10-17T00:00:00Z", number=7))
        runs.append(run(301, ci, attempt=1, created="2026-10-17T02:00:00Z", number=8, conclusion="failure"))
        checks = [c for c in checks if rc.REQUIRED_CHECKS[c["name"]] != ci]
        for n, p in rc.REQUIRED_CHECKS.items():
            if p == ci:
                checks.append(check(n, 300))
                checks.append(check(n, 301, conclusion="failure", started="2026-10-17T02:01:00Z", cid=2))
        self.assertTrue(any("newest run" in p for p in rc.check_ci(checks, runs, SHA, REPO)))

    def test_rerun_success_inside_the_newest_run(self):
        checks, runs = green()
        name = list(rc.REQUIRED_CHECKS)[0]
        suite = [c for c in checks if c["name"] == name][0]["check_suite"]["id"]
        checks.append(check(name, suite, conclusion="failure", started="2026-10-16T23:00:00Z", cid=9))
        self.assertEqual(rc.check_ci(checks, runs, SHA, REPO), [])

    def test_newest_check_run_failed_inside_the_newest_run(self):
        checks, runs = green()
        name = list(rc.REQUIRED_CHECKS)[0]
        suite = [c for c in checks if c["name"] == name][0]["check_suite"]["id"]
        checks.append(check(name, suite, conclusion="failure", started="2026-10-17T05:00:00Z", cid=9))
        self.assertTrue(any("newest check run" in p for p in rc.check_ci(checks, runs, SHA, REPO)))


def docs(op="ghcr.io/bakmurat/predictive-autoscaler-operator:1.2.3", fc="ghcr.io/bakmurat/predictive-autoscaler-ml-api:1.2.3",
         tr="ghcr.io/bakmurat/predictive-autoscaler-ml-api:1.2.3", trainers=1):
    out = [{"kind": "Deployment", "metadata": {"name": "pa-predictive-autoscaler-operator"},
            "spec": {"template": {"spec": {"containers": [{"image": op}]}}}},
           {"kind": "Deployment", "metadata": {"name": "pa-predictive-autoscaler-forecaster"},
            "spec": {"template": {"spec": {"containers": [{"image": fc}]}}}}]
    for i in range(trainers):
        out.append({"kind": "CronJob", "metadata": {"name": f"pa-predictive-autoscaler-train-{i}"},
                    "spec": {"jobTemplate": {"spec": {"template": {"spec": {"containers": [{"image": tr}]}}}}}})
    return out


STATISTICAL = "ghcr.io/bakmurat/predictive-autoscaler-forecaster-statistical:1.2.3"


class ChartImages(unittest.TestCase):
    P = "ghcr.io/bakmurat"

    def check(self, engine="legacyLstm", **kw):
        return rc.check_chart_images(docs(**kw), "1.2.3", self.P, engine)

    def test_release_images(self):
        self.assertEqual(self.check(), [])

    def test_wrong_default_tag(self):
        self.assertTrue(self.check(op="ghcr.io/bakmurat/predictive-autoscaler-operator:latest"))

    def test_wrong_registry(self):
        self.assertTrue(self.check(fc="docker.io/x/predictive-autoscaler-ml-api:1.2.3"))

    def test_trainer_checked_separately(self):
        self.assertTrue(self.check(tr="ghcr.io/bakmurat/predictive-autoscaler-operator:1.2.3"))

    def test_no_trainer_rendered(self):
        self.assertTrue(self.check(trainers=0))

    def test_the_statistical_engine_runs_its_own_released_image_and_no_trainer(self):
        self.assertEqual(self.check("statistical", fc=STATISTICAL, trainers=0), [])
        for bad in ("ghcr.io/bakmurat/predictive-autoscaler-ml-api:1.2.3",           # the other engine's image
                    STATISTICAL.replace(":1.2.3", ":latest"), STATISTICAL.replace(":1.2.3", ":1.2.4"),
                    STATISTICAL.replace("ghcr.io", "docker.io")):
            self.assertTrue(any("forecaster" in p for p in self.check("statistical", fc=bad, trainers=0)), bad)
        self.assertTrue(any("trainer" in p for p in self.check("statistical", fc=STATISTICAL)))   # it has no trainer
        self.assertTrue(self.check("statistical", fc=STATISTICAL, trainers=0, op=STATISTICAL))
        self.assertTrue(rc.check_chart_images([], "1.2.3", self.P, "statistical"))
        self.assertTrue(self.check(fc=STATISTICAL))                                   # and the legacy engine never runs it

    def command(self, *renderings):
        """`release_checks.py chart-images` on the given renderings, one file each: its exit status."""
        with tempfile.TemporaryDirectory() as d, contextlib.redirect_stdout(io.StringIO()):
            paths = [os.path.join(d, f"{i}.jsonl") for i in range(len(renderings))]
            for path, rendering in zip(paths, renderings):
                with open(path, "w") as fh:
                    fh.writelines(json.dumps(x) + "\n" for x in rendering + [None])      # yq prints null for an empty document
            return rc.main(["chart-images", "1.2.3", self.P, *paths])

    def test_the_command_needs_both_engines_renderings(self):
        legacy, statistical = docs(), docs(fc=STATISTICAL, trainers=0)
        self.assertEqual(self.command(legacy, statistical), 0)
        for renderings in ((legacy,), (statistical,), (legacy, legacy), (statistical, statistical), (statistical, legacy),
                           (legacy, statistical, statistical), (legacy, docs(trainers=0))):
            self.assertNotEqual(self.command(*renderings), 0, renderings)


class ReleaseWorkflow(unittest.TestCase):
    """An image that misses one step is a pod that cannot pull, or an image nobody signed or recorded. The images are the
    chart's own list, so a new one fails here until the workflow publishes it."""

    @classmethod
    def setUpClass(cls):
        with open(os.path.join(ROOT, ".github", "workflows", "release.yml")) as fh:
            cls.jobs = yaml.safe_load(fh)["jobs"]
        with open(os.path.join(ROOT, "charts", "predictive-autoscaler", "values.yaml")) as fh:
            images = yaml.safe_load(fh)["images"]
        cls.images = sorted(v["repository"].rsplit("/", 1)[1] for v in images.values() if isinstance(v, dict))

    @staticmethod
    def build_step(job):
        (step,) = [s for s in job["steps"] if s.get("uses", "").startswith("docker/build-push-action@")]
        return step["with"]

    def publishing(self):
        """image -> (job name, job) for every job that pushes an image."""
        jobs = {}
        for name, job in self.jobs.items():
            if any((s.get("with") or {}).get("push") is True for s in job["steps"]):
                image = self.build_step(job)["tags"].rsplit("/", 1)[1].split(":")[0]
                self.assertNotIn(image, jobs)
                jobs[image] = (name, job)
        return jobs

    def test_the_dry_run_builds_every_image_as_it_is_published(self):
        matrix = {m["name"]: m for m in self.jobs["build"]["strategy"]["matrix"]["include"]}
        self.assertEqual(sorted(matrix), self.images)
        self.assertEqual(self.jobs["build"]["if"], "github.event_name == 'workflow_dispatch'")
        step = self.build_step(self.jobs["build"])
        self.assertIs(step["push"], False)
        self.assertEqual({k: step[k] for k in ("context", "file", "build-args")},
                         {"context": "${{ matrix.context }}", "file": "${{ matrix.file }}",
                          "build-args": "${{ matrix.build-args }}"})
        for image, (_name, job) in self.publishing().items():
            published = self.build_step(job)
            for key in ("context", "file", "build-args"):              # absent: the action's default (context/Dockerfile)
                self.assertEqual(matrix[image].get(key), published.get(key), (image, key))
            dockerfile = published.get("file", published["context"] + "/Dockerfile")
            self.assertEqual(os.path.dirname(dockerfile), published["context"])
            self.assertTrue(os.path.isfile(os.path.join(ROOT, dockerfile)), dockerfile)

    def test_every_build_argument_a_released_image_needs_is_set(self):
        # Dockerfile.statistical records the source tree; EVALUATION_BUILD keeps its default (false) in a release.
        published = self.build_step(self.publishing()["predictive-autoscaler-forecaster-statistical"][1])
        self.assertEqual(published["file"], "ml-engine/Dockerfile.statistical")
        self.assertEqual(published["build-args"], "SOURCE_TREE=${{ needs.gate.outputs.sha }}")

    def test_every_image_is_published_by_the_same_steps(self):
        jobs = self.publishing()
        self.assertEqual(sorted(jobs), self.images)
        shapes = []
        for image, (_name, job) in jobs.items():
            self.assertEqual(job["if"], "github.event_name == 'push'")
            self.assertEqual(job["needs"], ["gate", "preflight"])
            step = self.build_step(job)
            self.assertEqual((step["provenance"], step["sbom"], step["platforms"]),
                             ("mode=max", True, "linux/amd64,linux/arm64"))
            self.assertTrue(any(s.get("run") == 'cosign sign --yes "$REF"' and s["env"]["REF"].endswith(
                f"/{image}@${{{{ steps.build.outputs.digest }}}}") for s in job["steps"]), image)
            shape = copy.deepcopy(job)
            for key in ("context", "file", "build-args"):
                self.build_step(shape).pop(key, None)
            shapes.append(json.dumps(shape, sort_keys=True).replace(image, "IMAGE"))
        self.assertEqual(len(set(shapes)), 1)              # they differ in the name, the context and the build only

    def test_every_artifact_must_be_absent_before_anything_is_pushed(self):
        (step,) = [s for s in self.jobs["preflight"]["steps"] if "release_checks.py absent" in s.get("run", "")]
        (loop,) = [line.strip() for line in step["run"].splitlines() if line.strip().startswith("for repo in ")]
        wanted = [f'"$OWNER/{image}"' for image in self.images] + ['"$OWNER/charts/predictive-autoscaler"']
        self.assertEqual(sorted(loop[len("for repo in "):-len("; do")].split()), sorted(wanted))

    def test_the_chart_waits_for_every_image_and_the_inventory_records_its_checked_digest(self):
        chart = self.jobs["chart"]
        jobs = {image: name for image, (name, _job) in self.publishing().items()}
        self.assertEqual(sorted(chart["needs"]), sorted(["gate", "preflight", *jobs.values()]))
        self.assertEqual(chart["if"], "github.event_name == 'push'")
        (step,) = [s for s in chart["steps"] if "release-inventory" in s.get("run", "")]
        for image, name in jobs.items():
            (var,) = [k for k, v in step["env"].items() if v == f"${{{{ needs.{name}.outputs.digest }}}}"]
            self.assertIn(f'release_checks.py digest "${var}"', step["run"], image)
            (arg,) = [w for a, w, value in zip(step["run"].split(), step["run"].split()[1:], step["run"].split()[2:])
                      if a == "--arg" and value == f'"${var}"']
            self.assertIn(f'("\\($reg)/{image}"): ${arg}', step["run"], image)


class Digest(unittest.TestCase):
    def test_digest(self):
        self.assertEqual(rc.check_digest("sha256:" + "0" * 64), [])
        for bad in ("", "sha256:", "sha256:" + "0" * 63, "sha512:" + "0" * 64, None):
            self.assertTrue(rc.check_digest(bad), bad)

    def test_semver(self):
        self.assertEqual(rc.check_semver("1.2.3"), [])
        for bad in ("01.2.3", "1.02.3", "1.2", "v1.2.3", "1.2.3-rc1", ""):
            self.assertTrue(rc.check_semver(bad), bad)


if __name__ == "__main__":
    unittest.main(verbosity=1)
