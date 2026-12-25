"""The monitoring setup in deploy/monitoring fits the metrics and stays private."""
import json
import re
import shutil
import subprocess

import pytest
import requests

from tests.integration.conftest import REPO_ROOT

MONITORING = REPO_ROOT / "deploy/monitoring"
PANELS = json.loads((MONITORING / "grafana/dashboard.json").read_text())["panels"]
# From RabbitMQ's own exporter, /metrics/detailed.
RABBITMQ = {"rabbitmq_detailed_queue_consumers", "rabbitmq_detailed_queue_messages"}


def test_every_panel_uses_metrics_that_exist(start_cluster):
    import services.matching_service.app  # noqa: F401  (declares the matcher's metrics)
    from prometheus_client import generate_latest

    cluster = start_cluster(replicas=2, shards=(0,))
    text = generate_latest().decode()
    for url in (cluster.url, cluster.nodes["s0-a"].url):
        text += requests.get(url + "/metrics", timeout=5).text
    known = set(RABBITMQ)
    # The coordinator's timings have no series, and so no text, before their first use.
    declared = re.findall(r'"(emergency_\w+)"', (REPO_ROOT / "internal/coordinator/metrics.go").read_text())
    for name in re.findall(r"^# TYPE (\S+)", text, re.M) + declared:
        known |= {name, name + "_bucket", name + "_sum", name + "_count"}
    used = {name for panel in PANELS for target in panel.get("targets", [])
            for name in re.findall(r"\b(?:emergency|rabbitmq)_\w+", target["expr"])}
    assert len(used) > 10
    assert used <= known, used - known


def test_missing_data_never_looks_healthy():
    """A panel without data takes the colour of its first step."""
    for title in ("Still waiting", "Consumers per queue", "Up-to-date copies per shard"):
        panel = next(p for p in PANELS if p["title"] == title)
        assert panel["fieldConfig"]["defaults"]["thresholds"]["steps"][0]["color"] != "green"


def test_the_public_entry_points_do_not_serve_metrics():
    """Only these three prefixes reach a service, so /metrics stays inside."""
    ingress = (REPO_ROOT / "deploy/k8s/ingress.yaml").read_text()
    assert sorted(re.findall(r"path: (\S+)", ingress)) == ["/healthz", "/match", "/readyz", "/requests", "/resources"]
    nginx = (REPO_ROOT / "deploy/nginx/default.conf").read_text()
    assert sorted(re.findall(r"location (?:= )?(\S+)", nginx)) == ["/healthz", "/match", "/requests", "/resources"]


def test_compose_monitoring_is_optional_and_local():
    services = json.loads((REPO_ROOT / "docker-compose.yml").read_text())["services"]
    for name in ("prometheus", "grafana"):
        assert services[name]["profiles"] == ["monitoring"]
        assert all(port.startswith("127.0.0.1:") for port in services[name]["ports"])
    assert not any("profiles" in s for n, s in services.items() if n not in ("prometheus", "grafana"))


def test_nobody_can_sign_in_to_grafana():
    settings = dict(line.split("=", 1) for line in (MONITORING / "grafana/grafana.env").read_text().splitlines()
                    if line and not line.startswith("#"))
    assert settings["GF_AUTH_ANONYMOUS_ORG_ROLE"] == "Viewer"
    # Without both of these the well-known default admin password would work.
    assert settings["GF_AUTH_DISABLE_LOGIN_FORM"] == "true" and settings["GF_AUTH_BASIC_ENABLED"] == "false"


@pytest.mark.skipif(shutil.which("kubectl") is None, reason="needs kubectl")
def test_kubernetes_monitoring_is_separate_and_internal():
    docs = subprocess.run(["kubectl", "kustomize", "deploy/monitoring"], cwd=REPO_ROOT, capture_output=True,
                          text=True, check=True).stdout.split("\n---\n")
    kinds = [re.search(r"^kind: (\S+)$", doc, re.M).group(1) for doc in docs]
    assert "Ingress" not in kinds
    assert not any(re.search(r"type: (NodePort|LoadBalancer)", doc) for doc in docs)
    # Only the Role that lets Prometheus list pods, and its binding, live beside the application.
    beside = {kind for kind, doc in zip(kinds, docs) if re.search(r"^  namespace: emergency$", doc, re.M)}
    assert beside == {"Role", "RoleBinding"}
    images = json.loads((REPO_ROOT / "docker-compose.yml").read_text())["services"]
    for name in ("prometheus", "grafana"):
        assert any(f"image: {images[name]['image']}\n" in doc for doc in docs), "versions differ from Compose"
