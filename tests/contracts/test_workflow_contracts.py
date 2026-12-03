"""Contract tests (design v3.0): the orchestrator and the services only meet through NAMES, so a typo or a
renamed activity would only show up at run time. These tests read the code (AST, nothing imported, no stack
needed) and check both directions:

    1. every activity a workflow calls, step("name", QUEUE, ...) or start_activity("name", task_queue=QUEUE),
       is registered by the service that runs that queue (@step("name") in its app/workflows/activities.py)
    2. every workflow a service starts by name, workflows.run("SomeWorkflow", ...), is defined by the
       orchestrator (@workflow.defn class SomeWorkflow)"""

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SERVICES = ROOT / "services"
WORKFLOWS = SERVICES / "orchestrator" / "app" / "workflows"
QUEUE_DEFAULT = re.compile(r'activity_task_queue: str = "([a-z-]+)"')


def queue_constants() -> dict[str, str]:
    """base.py's queue constants: JOB = "job-tq", IDENTITY, CANDIDATE, ... = "identity-tq", ..."""
    out = {}
    for node in ast.walk(ast.parse((WORKFLOWS / "base.py").read_text())):
        if isinstance(node, ast.Assign):
            targets = node.targets[0].elts if isinstance(node.targets[0], ast.Tuple) else node.targets
            values = node.value.elts if isinstance(node.value, ast.Tuple) else [node.value]
            for target, value in zip(targets, values):
                if isinstance(target, ast.Name) and isinstance(value, ast.Constant) and str(value.value).endswith("-tq"):
                    out[target.id] = value.value
    return out


def called_activities() -> set[tuple[str, str, str]]:
    """(queue, activity name, where) for every activity the workflows call."""
    queues, calls = queue_constants(), set()
    for path in WORKFLOWS.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, ast.Call) or not node.args or not isinstance(node.args[0], ast.Constant):
                continue
            name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
            if name == "step" and isinstance(node.args[1], ast.Name):
                calls.add((queues[node.args[1].id], node.args[0].value, f"{path.name}:{node.lineno}"))
            elif name == "start_activity":
                queue = next(k.value for k in node.keywords if k.arg == "task_queue")
                calls.add((queues[queue.id], node.args[0].value, f"{path.name}:{node.lineno}"))
    return calls


def registered_activities() -> dict[str, set[str]]:
    """queue -> activity names, from each service's @step("...") decorators and its default queue. The
    candidate image also serves resume-tq (the parser container): its parse_resume step lives there."""
    out: dict[str, set[str]] = {}
    for activities in SERVICES.glob("*/app/workflows/activities.py"):
        service = activities.parents[2]
        queue = QUEUE_DEFAULT.search((service / "app" / "config.py").read_text()).group(1)
        for node in ast.walk(ast.parse(activities.read_text())):
            if isinstance(node, ast.AsyncFunctionDef):
                for decorator in node.decorator_list:
                    if isinstance(decorator, ast.Call) and getattr(decorator.func, "id", "") == "step":
                        name = decorator.args[0].value
                        out.setdefault("resume-tq" if name == "parse_resume" else queue, set()).add(name)
    return out


def defined_workflows() -> set[str]:
    names = set()
    for path in WORKFLOWS.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.ClassDef) and any("workflow.defn" in ast.unparse(d) for d in node.decorator_list):
                names.add(node.name)
    return names


def started_workflows() -> set[tuple[str, str]]:
    """(workflow name, where) for every workflows.run("...") in the services."""
    out = set()
    for path in SERVICES.glob("*/app/**/*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if (isinstance(node, ast.Call) and getattr(node.func, "attr", None) == "run" and node.args
                    and isinstance(node.args[0], ast.Constant) and str(node.args[0].value).endswith("Workflow")):
                out.add((node.args[0].value, f"{path.relative_to(SERVICES)}:{node.lineno}"))
    return out


def test_every_activity_a_workflow_calls_is_registered_on_its_queue():
    registered = registered_activities()
    calls = called_activities()
    assert len(calls) > 20  # the parser found the calls (a broken parser must not pass silently)
    missing = sorted(f"{name} on {queue} ({where})" for queue, name, where in calls if name not in registered.get(queue, set()))
    assert missing == []


def test_every_registered_activity_is_used():
    used = {(queue, name) for queue, name, _ in called_activities()}
    unused = sorted(f"{name} on {queue}" for queue, names in registered_activities().items() for name in names
                    if (queue, name) not in used)
    assert unused == []


def test_every_workflow_a_service_starts_exists():
    defined = defined_workflows()
    started = started_workflows()
    assert {name for name, _ in started} >= {"RegistrationWorkflow", "ApplicationWorkflow", "JobPublishingWorkflow"}
    assert sorted(f"{name} ({where})" for name, where in started if name not in defined) == []
