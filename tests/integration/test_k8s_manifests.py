"""Properties of the rendered Kubernetes manifests the demo relies on.

Renders deploy/k8s with `kubectl kustomize` (offline, no cluster needed) and
checks each object's text, so no YAML library is required.
"""

import re
import shutil
import subprocess

import pytest

from tests.integration.conftest import REPO_ROOT

pytestmark = pytest.mark.skipif(shutil.which("kubectl") is None, reason="needs kubectl")


@pytest.fixture(scope="module")
def workloads():
    rendered = subprocess.run(
        ["kubectl", "kustomize", "deploy/k8s"], cwd=REPO_ROOT, capture_output=True, text=True, check=True
    ).stdout
    found = {}
    for doc in rendered.split("\n---\n"):
        if re.search(r"^kind: (Deployment|StatefulSet)$", doc, re.M):
            name = re.search(r"^  name: (\S+)$", doc, re.M).group(1)
            found[name] = doc
    return found


@pytest.mark.parametrize("name", ["request-service", "resource-service"])
def test_api_services_survive_losing_a_pod(workloads, name):
    """Deleting one pod (the spec's Kubernetes recovery demo) must not fail
    requests: a second ready pod keeps serving, and the deleted pod keeps
    answering while it is being removed from the Service and Ingress."""
    doc = workloads[name]
    replicas = int(re.search(r"^  replicas: (\d+)$", doc, re.M).group(1))
    assert replicas >= 2
    assert re.search(r"preStop:\s+exec:\s+command:\s+- sleep\s+- \"5\"", doc), doc

    grace = int(re.search(r"terminationGracePeriodSeconds: (\d+)", doc).group(1))
    assert grace > 5 + 30  # preStop sleep plus gunicorn's default graceful drain


def test_three_coordinators_know_each_other(workloads):
    doc = workloads["coordinator"]
    replicas = int(re.search(r"^  replicas: (\d+)$", doc, re.M).group(1))
    service = re.search(r"^  serviceName: (\S+)$", doc, re.M).group(1)
    peers = re.search(r"name: COORDINATOR_PEERS\s+value: (\S+)", doc).group(1).split(",")
    assert peers == [f"coordinator-{n}=coordinator-{n}.{service}:8000:8001" for n in range(replicas)] and replicas == 3
    assert "fieldPath: metadata.name" in doc  # COORDINATOR_NAME, one of those above
    # None of them is ready alone, so Kubernetes must not wait for the first before it starts the second.
    assert "podManagementPolicy: Parallel" in doc


def test_a_coordinator_keeps_its_state_on_a_volume_of_its_own(workloads):
    """It remembers what it voted for and confirmed, or the group could forget which nodes are up to date."""
    doc = workloads["coordinator"]
    data_dir = re.search(r"name: DATA_DIR\s+value: (\S+)", doc).group(1)
    assert re.search(rf"volumeMounts:\s+- mountPath: {data_dir}\s+name: data", doc), doc
    assert re.search(r"volumeClaimTemplates:\s+- (?:.*\n)*?\s+name: data\n", doc), doc
