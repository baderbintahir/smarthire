"""The templates in app/templates/, loaded once at start (design v3.0: files, not rows a migration seeded).
A broken or missing file stops the service at start, not at the first email."""

from pathlib import Path

from app.domain.templates import Template, parse

TEMPLATES_DIR = Path(__file__).resolve().parents[1] / "templates"

_templates: dict[str, Template] = {}


def load(directory: Path = TEMPLATES_DIR) -> dict[str, Template]:
    global _templates
    _templates = {path.stem: parse(path.stem, path.read_text()) for path in sorted(directory.glob("*.txt"))}
    return _templates


def get(code: str) -> Template:
    if not _templates:
        load()
    return _templates[code]


def all_templates() -> list[Template]:
    if not _templates:
        load()
    return list(_templates.values())
