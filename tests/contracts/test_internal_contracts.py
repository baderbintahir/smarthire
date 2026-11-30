"""Step 17.1, contract tests for design v2.1. The orchestrator's workflow steps ARE the contracts between
services: each `call(step, service, METHOD, path)` must match an endpoint the owning service really has.

How: read every call(...) in services/orchestrator/app/workflows/*.py with Python's AST (paths built in a
variable first, like `replica = f"/internal/job-replicas/{job_id}"`, are followed), then ask each service
for its route table (its own venv, `uv run`, no network) and compare METHOD + path, with every {param}
treated alike. A renamed or removed endpoint fails here, not in production at 3 am.

Runs on the host, no stack needed:  make test-contracts"""

import ast
import json
import os
import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / "services/orchestrator/app/workflows"
# The orchestrator's service names -> the code that serves them (candidate-parser runs Candidate's image)
SERVICE_DIRS = {"identity": "identity", "job": "job", "enrichment": "job_enrichment", "candidate": "candidate",
                "candidate_parser": "candidate", "application": "application", "scoring": "scoring",
                "notification": "notification", "analytics": "analytics", "semantic": "semantic_index",
                "assistant": "ai_assistant"}
# Settings some services require to build their app (placeholders: nothing connects while listing routes)
PLACEHOLDER_ENV = {"S3_ACCESS_KEY": "x", "S3_SECRET_KEY": "x", "TRACING_ENABLED": "false",
                   "DATABASE_URL": "postgresql+asyncpg://x:x@localhost:5432/x", "JWT_PRIVATE_KEY_PATH": "/nonexistent.pem"}
# The OpenAPI document lists every endpoint (included routers too); building the app connects to nothing
ROUTES_SCRIPT = "import json; from app.main import create_app; print(json.dumps(sorted(f'{m.upper()} {p}' " \
                "for p, ops in create_app().openapi()['paths'].items() for m in ops)))"


def _template(node: ast.AST, names: dict[str, str]) -> str | None:
    """A path expression as text, every {expression} kept as '{}' (or inlined if it is a known local path)."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name):
        return names.get(node.id)
    if isinstance(node, ast.JoinedStr):
        out = []
        for part in node.values:
            if isinstance(part, ast.Constant):
                out.append(str(part.value))
            elif isinstance(part.value, ast.Name) and part.value.id in names:
                out.append(names[part.value.id])
            else:
                out.append("{}")
        return "".join(out)
    return None


def workflow_calls() -> list[tuple[str, str, str, str, str]]:
    """(file, step, service, METHOD, path template) for every step call in the workflows."""
    found = []
    for file in sorted(WORKFLOWS.glob("*.py")):
        tree = ast.parse(file.read_text())
        for func in [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]:
            names: dict[str, str] = {}
            for node in ast.walk(func):
                if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                    if (value := _template(node.value, names)) is not None and value.startswith("/"):
                        names[node.targets[0].id] = value
            for node in ast.walk(func):
                if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)):
                    continue
                if node.func.id == "call" and len(node.args) >= 4:  # call(step, service, METHOD, path, ...)
                    step, service, method, path = (_template(a, names) for a in node.args[:4])
                elif node.func.id == "ServiceCall" and len(node.args) >= 3:  # built by hand (start_activity)
                    step, (service, method, path) = "ServiceCall", (_template(a, names) for a in node.args[:3])
                else:
                    continue
                if service is not None and path is not None:
                    found.append((file.name, step or "?", service, method, path))
    return found


def normalize(path: str) -> str:
    return re.sub(r"\{[^}]*\}", "{}", path).rstrip("/")


_ROUTES: dict[str, set[str]] = {}


def routes_of(service_dir: str) -> set[str]:
    if service_dir not in _ROUTES:
        out = subprocess.run(["uv", "run", "--quiet", "python", "-c", ROUTES_SCRIPT], cwd=ROOT / "services" / service_dir,
                             capture_output=True, text=True, env={**os.environ, **PLACEHOLDER_ENV}, timeout=300)
        assert out.returncode == 0, out.stderr[-2000:]
        lines = [line for line in out.stdout.splitlines() if line.startswith("[")]
        _ROUTES[service_dir] = {f"{r.split(' ', 1)[0]} {normalize(r.split(' ', 1)[1])}" for r in json.loads(lines[-1])}
    return _ROUTES[service_dir]


CALLS = workflow_calls()


def test_the_workflows_were_read():
    assert len(CALLS) >= 25  # every flow's steps (a broken parser would silently check nothing)
    assert {c[2] for c in CALLS} >= {"identity", "job", "enrichment", "application", "scoring", "analytics", "semantic"}


@pytest.mark.parametrize(("file", "step", "service", "method", "path"), CALLS,
                         ids=[f"{c[0]}:{c[1]}" for c in CALLS])
def test_every_step_matches_an_endpoint_of_its_service(file, step, service, method, path):
    assert service in SERVICE_DIRS, f"{file}: step {step!r} calls an unknown service {service!r}"
    assert f"{method} {normalize(path)}" in routes_of(SERVICE_DIRS[service]), \
        f"{file}: step {step!r} calls {method} {path} on {service}, which has no such endpoint"
