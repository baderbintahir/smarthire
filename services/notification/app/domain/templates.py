"""Templates (pure): reading a template file and filling its {placeholders}.

A file is "Subject: <line>", an empty line, then the body (app/templates/README.md). Rendering uses
format_map with a forgiving dict: a missing variable shows as "{name}" instead of crashing, so a template
edit can't break sending."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Template:
    code: str
    subject: str
    body: str


def parse(code: str, text: str) -> Template:
    head, _, body = text.partition("\n\n")
    if not head.startswith("Subject:") or "\n" in head:
        raise ValueError(f"template {code}: the first line must be 'Subject: ...', then an empty line")
    return Template(code, head.removeprefix("Subject:").strip(), body.strip() + "\n")


class _Forgiving(dict):
    def __missing__(self, key: str) -> str:
        return "{" + key + "}"


def render(subject: str, body: str, variables: dict) -> tuple[str, str]:
    values = _Forgiving(variables)
    # Subjects are one line: a newline in a value must not inject extra email headers
    return subject.format_map(values).replace("\r", " ").replace("\n", " "), body.format_map(values)
