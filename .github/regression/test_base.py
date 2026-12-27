import io
import os
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest import mock

import base


def git(repository, *arguments):
    identity = ["-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"]
    command = ["git", *identity, *arguments]
    return subprocess.run(command, cwd=repository, check=True, capture_output=True, text=True).stdout.strip()


class BaseCommitTest(unittest.TestCase):
    def test_pull_request_compares_with_the_first_parent_of_its_merge(self):
        self.assertEqual(base.base_commit("pull_request", ["main_now", "head"], "main_then", "old_head"), "main_now")

    def test_checkout_without_a_merge_compares_with_the_recorded_base(self):
        self.assertEqual(base.base_commit("pull_request", ["parent"], "main_then", ""), "main_then")
        self.assertEqual(base.base_commit("pull_request", [], "", ""), "main")

    def test_push_compares_with_the_commit_before(self):
        self.assertEqual(base.base_commit("push", ["parent"], "", "before"), "before")
        self.assertEqual(base.base_commit("push", ["first", "second"], "", "before"), "before")

    def test_push_compares_with_the_last_compared_commit_of_main(self):
        self.assertEqual(base.base_commit("push", ["parent"], "", "before", "compared"), "compared")

    def test_push_without_a_compared_commit_compares_with_the_commit_before(self):
        self.assertEqual(base.base_commit("push", ["parent"], "", "before", ""), "before")

    def test_push_without_either_compares_with_main(self):
        self.assertEqual(base.base_commit("push", ["parent"], "", "", ""), "main")

    def test_manual_run_compares_with_main(self):
        self.assertEqual(base.base_commit("workflow_dispatch", ["parent"], "", ""), "main")


class MergeCheckoutTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repository = directory.name
        git(self.repository, "init", "-q", "-b", "main")
        git(self.repository, "commit", "-q", "--allow-empty", "-m", "main when the pull request was opened")
        self.main_then = git(self.repository, "rev-parse", "HEAD")
        git(self.repository, "checkout", "-q", "-b", "change")
        git(self.repository, "commit", "-q", "--allow-empty", "-m", "the pull request")
        git(self.repository, "checkout", "-q", "main")
        git(self.repository, "commit", "-q", "--allow-empty", "-m", "a benchmark that main added since")
        self.main_now = git(self.repository, "rev-parse", "HEAD")

    def selected(self, event, push_base=""):
        environment = {
            "GITHUB_EVENT_NAME": event,
            "RECORDED_BASE": self.main_then,
            "PUSH_BASE": push_base,
            "BEFORE": "before",
        }
        output = io.StringIO()
        with mock.patch.dict(os.environ, environment), redirect_stdout(output):
            base.main(["--repository", self.repository])
        return output.getvalue().strip()

    def test_merge_checkout_selects_the_base_branch_it_merged_into(self):
        git(self.repository, "merge", "-q", "--no-ff", "-m", "merge", "change")
        self.assertEqual(self.selected("pull_request"), self.main_now)
        self.assertEqual(self.selected("push"), "before")

    def test_checkout_of_the_head_alone_selects_the_recorded_base(self):
        git(self.repository, "checkout", "-q", "change")
        self.assertEqual(self.selected("pull_request"), self.main_then)

    def test_push_selects_the_base_that_the_workflow_found(self):
        self.assertEqual(self.selected("push", self.main_then), self.main_then)


if __name__ == "__main__":
    unittest.main()
