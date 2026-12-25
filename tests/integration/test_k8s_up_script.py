"""scripts/k8s-up.sh with docker, minikube and kubectl replaced by stubs.

The stubs record what they are asked to do; `kubectl kustomize` is passed to
the real kubectl so the manifests are rendered for real. Needs bash and kubectl.
"""

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from tests.integration.conftest import REPO_ROOT

REAL_KUBECTL = shutil.which("kubectl")
pytestmark = pytest.mark.skipif(
    sys.platform == "win32" or REAL_KUBECTL is None or shutil.which("bash") is None,
    reason="needs bash and kubectl",
)

KUBECTL_STUB = """#!/usr/bin/env bash
echo "kubectl $*" >> "$STUB_DIR/calls.log"
if [ "$1 $2" = "config current-context" ]; then echo "${MINIKUBE_PROFILE:-minikube}"; exit 0; fi
if [ "$1" = kustomize ]; then exec "$REAL_KUBECTL" "$@"; fi
if [ "$1" = apply ] && [ "$2" = -f ]; then cp "$3" "$STUB_DIR/applied.yaml"; fi
if [ "$1 $2" = "get --raw" ]; then
  for node in s0-a s0-b s1-a s1-b s2-a s2-b; do printf '{"node_id":"%s","url":"http://x","state":"%s"},' $node "${NODE_STATE:-UP}"; done
  exit 0
fi
if [[ "$*" == *"get deployment coordinator"* ]]; then [ -n "${SINGLE_COORDINATOR:-}" ]; exit; fi
if [ "$1 $2" = "get pv" ]; then echo "${SINGLE_COORDINATOR:-}"; exit 0; fi
if [[ "$*" == *"rollout status statefulset"* ]] && [ -n "${FAIL_STATEFULSET:-}" ]; then
  echo 'error: statefulset "storage-s1-a" exceeded its progress deadline' >&2
  exit 1
fi
exit 0
"""


@pytest.fixture
def stubs(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "kubectl").write_text(KUBECTL_STUB)
    for name in ("docker", "minikube"):
        (bin_dir / name).write_text(f'#!/usr/bin/env bash\necho "{name} $*" >> "$STUB_DIR/calls.log"\n')
    for stub in bin_dir.iterdir():
        stub.chmod(0o755)
    return tmp_path


def run(stubs: Path, **env) -> subprocess.CompletedProcess:
    full_env = {
        **os.environ,
        "PATH": f"{stubs / 'bin'}:{os.environ['PATH']}",
        "STUB_DIR": str(stubs),
        "REAL_KUBECTL": REAL_KUBECTL,
        **env,
    }
    return subprocess.run(
        ["bash", "scripts/k8s-up.sh"], cwd=REPO_ROOT, env=full_env, capture_output=True, text=True, timeout=60
    )


def applied_images(stubs: Path) -> list[str]:
    text = (stubs / "applied.yaml").read_text()
    return [line.split("image:", 1)[1].strip() for line in text.splitlines() if "image:" in line]


def test_default_tag_deploys_dev_images(stubs):
    result = run(stubs)
    assert result.returncode == 0, result.stderr
    images = applied_images(stubs)
    assert "emergency/coordinator:dev" in images
    assert "emergency/storage-node:dev" in images
    assert "emergency/matching-service:dev" in images
    assert "emergency/request-service:dev" in images
    assert "emergency/resource-service:dev" in images
    assert "rabbitmq:3.13-management" in images
    assert "Done." in result.stdout
    calls = (stubs / "calls.log").read_text()
    # The storage layer is built from the Go Dockerfiles, with the repository as context.
    assert "docker build -q -t emergency/coordinator:dev -f cmd/coordinator/Dockerfile ." in calls
    assert "docker build -q -t emergency/storage-node:dev -f cmd/storage-node/Dockerfile ." in calls


def test_custom_tag_reaches_every_applied_image(stubs):
    result = run(stubs, TAG="review-v2")
    assert result.returncode == 0, result.stderr
    images = applied_images(stubs)
    assert images, "nothing was applied"
    assert all(image.endswith(":review-v2") for image in images
               if image.startswith("emergency/")), images
    assert "rabbitmq:3.13-management" in images
    calls = (stubs / "calls.log").read_text()
    assert "minikube -p minikube image load --overwrite=true emergency/coordinator:review-v2" in calls


def test_failed_storage_rollout_fails_the_script(stubs):
    result = run(stubs, FAIL_STATEFULSET="1")
    assert result.returncode != 0
    assert "Done." not in result.stdout
    assert "exceeded its progress deadline" in result.stderr
    assert "deployment failed" in result.stderr


def calls(stubs: Path, *containing: str) -> list[str]:
    lines = (stubs / "calls.log").read_text().splitlines()
    return [line for line in lines if any(text in line for text in containing)]


def test_the_copies_of_a_shard_are_updated_in_turn(stubs):
    assert run(stubs).returncode == 0
    steps = calls(stubs, "apply -f", "rollout restart", "get --raw")
    kinds = ["others" if "app!=storage-node" in step else "check" if "get --raw" in step
             else re.sub(r".*(apply|restart).*copy=(.).*", r"\1 \2", step) if "copy=" in step else "restart others"
             for step in steps]
    # All six nodes must be up before a copy is stopped, and at the end.
    assert kinds == ["others", "restart others", "restart others", "check", "apply a", "restart a",
                     "check", "apply b", "restart b", "check"], steps
    assert not calls(stubs, "delete", "patch")  # nothing to migrate


def test_every_storage_node_belongs_to_one_of_the_copies(stubs):
    assert run(stubs).returncode == 0
    nodes = re.findall(r"^  labels:\n((?:    .*\n)+)  name: storage-s(\d)-(\w)$", (stubs / "applied.yaml").read_text(), re.M)
    assert sorted((shard, copy) for _, shard, copy in nodes) == [(s, c) for s in "012" for c in "ab"]
    assert all(f"    copy: {copy}\n" in labels and "    app: storage-node\n" in labels for labels, _, copy in nodes)


def test_storage_that_stays_behind_fails_the_script(stubs):
    (stubs / "bin" / "sleep").write_text("#!/usr/bin/env bash\n")
    (stubs / "bin" / "sleep").chmod(0o755)
    result = run(stubs, NODE_STATE="SYNCING")
    assert result.returncode != 0 and "Done." not in result.stdout
    # It goes on so far: the update may be what brings the nodes back.
    assert calls(stubs, "apply -f") and "updating anyway" in result.stderr and "not all up and in sync" in result.stderr


def test_the_volume_of_a_single_coordinator_goes_to_the_first_of_the_group(stubs):
    assert run(stubs, SINGLE_COORDINATOR="pvc-123").returncode == 0
    steps = calls(stubs, "delete", "patch", "apply")
    # The old coordinator is gone before its state moves, and the group starts after that.
    assert ["delete deployment coordinator" in steps[0], "Retain" in steps[1], "delete pvc coordinator-data" in steps[2],
            "data-coordinator-0" in steps[3], "apply -f" in steps[4]] == [True] * 5, steps
    assert all("pvc-123" in steps[i] for i in (1, 3))


@pytest.mark.parametrize("tag", ["bad tag", "x;rm -rf /", "-leading-dash", "a" * 129])
def test_unsafe_tags_are_refused_before_anything_runs(stubs, tag):
    result = run(stubs, TAG=tag)
    assert result.returncode == 2
    assert "TAG must be a valid image tag" in result.stderr
    assert not (stubs / "calls.log").exists()


def test_empty_tag_means_the_default(stubs):
    result = run(stubs, TAG="")
    assert result.returncode == 0, result.stderr
    assert "emergency/coordinator:dev" in applied_images(stubs)
