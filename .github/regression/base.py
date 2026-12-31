"""Prints the commit that the base runner of a regression job is built from"""

import argparse
import os
import subprocess
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]


def base_commit(event, parents, recorded_base, before, push_base=""):
    """Returns the commit to compare a checkout with, given the parents of its head"""
    if event == "pull_request":
        # A pull request is checked out as its merge into the base branch, whose head is the first parent
        return parents[0] if len(parents) == 2 else recorded_base or "main"
    # The base the workflow found for a push covers the pushes that were skipped before it
    return push_base or before or "main"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", default=REPOSITORY, type=Path, help="checkout whose head is compared")
    arguments = parser.parse_args(argv)
    command = ["git", "rev-list", "--parents", "-n", "1", "HEAD"]
    head = subprocess.run(command, cwd=arguments.repository, check=True, capture_output=True, text=True).stdout
    event = os.environ.get("GITHUB_EVENT_NAME", "")
    candidates = [os.environ.get(name, "") for name in ("RECORDED_BASE", "BEFORE", "PUSH_BASE")]
    print(base_commit(event, head.split()[1:], *candidates))


if __name__ == "__main__":
    main()
