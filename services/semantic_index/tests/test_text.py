"""What gets embedded: the job text and the resume chunks (pure functions)."""

from app.domain.text import chunks, job_text


def test_job_text_has_title_skills_and_description():
    assert job_text("Backend Engineer", "Build APIs.", ["python", "fastapi"]) == \
        "Backend Engineer\nSkills: python, fastapi\nBuild APIs."


def test_short_text_is_one_chunk_and_empty_text_none():
    assert chunks("Python developer with five years") == ["Python developer with five years"]
    assert chunks("   ") == []


def test_long_text_is_cut_with_overlap_and_nothing_lost():
    words = [f"word{i}" for i in range(600)]
    pieces = chunks(" ".join(words), size=200, overlap=50)
    assert all(len(p) <= 200 for p in pieces)
    assert pieces[0].split()[-1] in pieces[1]  # the border word appears in the next chunk too
    covered = {w for p in pieces for w in p.split()}
    assert covered == set(words)
    assert chunks(" ".join(words), size=200, overlap=50) == pieces  # deterministic: re-indexing overwrites
