#!/usr/bin/env python3
"""Fail fast when VIRES_TOKEN is missing or rejected by VirES.

One cheap authenticated WPS call (list_jobs, the same call viresclient uses
to validate a token) is made before any data request, so a bad token fails
the run in about 1 s with a clear message instead of after every collection.

Exit codes:
  0  token accepted, or VirES unreachable for a non-auth reason (warning only;
     the ingest step keeps its own error handling for that case)
  3  token missing, malformed, or rejected (HTTP 401/403). Do not retry.
"""
import os
import sys

AUTH_EXIT = 3


def check_format(token: str):
    """Return an error message when the token string is obviously wrong, else None."""
    if not token.strip():
        return "VIRES_TOKEN is empty. Set the repo secret to a VirES access token."
    if token != token.strip():
        return "VIRES_TOKEN has leading/trailing whitespace or a newline. Store the bare token."
    low = token.lower()
    if low.startswith(("bearer ", "authorization:", "authorization ")):
        return "VIRES_TOKEN starts with 'Bearer'/'Authorization:'. Store the bare token only."
    if any(c.isspace() for c in token):
        return "VIRES_TOKEN contains whitespace. Store the bare token only."
    return None


def main() -> int:
    token = os.environ.get("VIRES_TOKEN", "")
    problem = check_format(token)
    if problem:
        print(f"::error::VIRES_TOKEN rejected by VirES pre-check: {problem}")
        return AUTH_EXIT

    url = os.environ.get("VIRES_URL", "https://vires.services/ows")
    try:
        from viresclient import SwarmRequest

        SwarmRequest(url=url, token=token).list_jobs()
    except Exception as e:  # viresclient does not export AuthenticationError publicly
        if type(e).__name__ == "AuthenticationError":
            print("::error::VIRES_TOKEN rejected by VirES (HTTP 401/403 on list_jobs)")
            return AUTH_EXIT
        print(f"::warning::VirES token pre-check inconclusive: {type(e).__name__}: {e}")
        return 0
    print("VirES token pre-check OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
