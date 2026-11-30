"""What gets embedded (pure functions, no I/O).

A job is short: one vector for title + skills + description. A resume can be long, and one vector for
the whole thing blurs it, so it is cut into overlapping CHUNKS, one vector each: a search then finds the
part of a resume that matches, and the assistant (Phase 16) can quote it."""

CHUNK_CHARS = 1000  # about 150-200 words: well inside the model's input limit (256 word pieces)
OVERLAP_CHARS = 200  # a sentence cut at a chunk border still appears whole in one of the two chunks


def job_text(title: str, description: str, skills: list[str]) -> str:
    return f"{title}\nSkills: {', '.join(skills)}\n{description}".strip()


def chunks(text: str, *, size: int = CHUNK_CHARS, overlap: int = OVERLAP_CHARS) -> list[str]:
    """Split on whitespace into pieces of about `size` characters, each repeating the last `overlap`
    characters of the one before. Deterministic: the same text always gives the same chunks, so
    re-indexing a resume overwrites its points instead of adding new ones."""
    words = text.split()
    pieces: list[str] = []
    start = 0
    while start < len(words):
        end, length = start, 0
        while end < len(words) and (length == 0 or length + len(words[end]) + 1 <= size):
            length += len(words[end]) + 1
            end += 1
        pieces.append(" ".join(words[start:end]))
        if end == len(words):
            break
        back, kept = end, 0  # step back far enough to repeat ~overlap characters
        while back > start + 1 and kept + len(words[back - 1]) + 1 <= overlap:
            back -= 1
            kept += len(words[back]) + 1
        start = back
    return pieces
