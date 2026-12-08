"""Generate the Temporal payload key (local development only; design v3.0).

    cd services/orchestrator && uv run python scripts/generate_dev_keys.py      (or: make keys)

Writes into <repo>/secrets/orchestrator/ (gitignored):
    payload.key   AES-256 key (64 hex characters) that encrypts every workflow payload in Temporal.
                  Every service with a Temporal client or worker mounts it (compose anchor x-temporal-key).

v2.1's service_private.pem (service tokens for /internal step endpoints) is no longer used: steps are
activities now. An existing file is harmless; delete it by hand if you like.

An existing key is kept: a new payload key makes every stored workflow history unreadable. Pass --force
to replace it."""

import argparse
import os
from pathlib import Path

OUT_DIR = Path(__file__).resolve().parents[3] / "secrets" / "orchestrator"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--force", action="store_true", help="replace the existing key")
    args = parser.parse_args()
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    payload = OUT_DIR / "payload.key"
    if payload.exists() and not args.force:
        print(f"{payload} exists, kept")
    else:
        payload.write_text(os.urandom(32).hex() + "\n")
        payload.chmod(0o644)  # readable by the containers' non-root user; fine for a dev key only
        print(f"Wrote {payload}")


if __name__ == "__main__":
    main()
