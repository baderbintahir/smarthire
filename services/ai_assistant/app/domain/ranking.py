"""Answers that need no model (pure): the DEGRADED path (Step 16 "Degraded": the LLM is down, the ranking
explanation still works from the Scoring breakdown) and the ordering of the long ranking job."""


def explain_score(score: dict) -> str:
    b = score.get("breakdown", {})
    lines = [f"This application scored {score['score']} out of 100."]
    if b.get("semantic_score") is not None:
        lines.append(f"- Skills and experience (rules): {b.get('rule_score')}; meaning similarity: {b['semantic_score']} "
                     f"(weighted {int(100 * b.get('semantic_weight', 0))}%).")
    if b.get("matched_skills"):
        lines.append(f"- Matched skills: {', '.join(b['matched_skills'])}.")
    if b.get("missing_skills"):
        lines.append(f"- Missing must-have skills: {', '.join(b['missing_skills'])}.")
    exp = b.get("experience_match") or {}
    if exp:
        lines.append(f"- Experience: {exp.get('candidate_years')} years against a minimum of {exp.get('required_years')} "
                     f"({exp.get('points')} of 20 points).")
    return "\n".join(lines)


def rank(entries: list[dict]) -> list[dict]:
    """Best first: the score (rules + meaning) where there is one, else the similarity alone, unscored last."""
    def key(e: dict):
        return (e.get("score") is not None, e.get("score") or 0.0, e.get("similarity") or 0.0)
    ordered = sorted(entries, key=key, reverse=True)
    return [{**e, "rank": n} for n, e in enumerate(ordered, start=1)]
