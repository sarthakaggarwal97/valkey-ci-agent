from __future__ import annotations

import json
import re
from contextlib import contextmanager
from pathlib import Path

import pytest

from scripts.agent_fix import engine as engine_mod
from scripts.agent_fix import replay as replay_mod
from scripts.agent_fix.agent import AgentTimeout
from scripts.agent_fix.models import (
    CandidateAction,
    CiHistory,
    FailedTest,
    FixCandidate,
    FixContext,
    FixPolicy,
    OpenFix,
    TargetKind,
)
from scripts.agent_fix.replay import Case, Count, Expect, Replayed, Reviewed
from scripts.common.git_clone import SHA_RE
from tests.git_helpers import commit, git

_TEST = "tests/unit/shutdown.tcl"
_SHA = "b" * 40


def _case(**changes) -> Case:
    case = dict(
        name="6067", why="Use the helper.", repo="valkey-io/valkey", sha=_SHA, run_id=7, job_id=9,
        job_name="test-sanitizer-address", branch="9.2", onto="unstable", release_fix="The fix made on `9.2`",
        expect=Expect(adds=("wait_for_process_exit",), lacks=("![is_alive",), leaves=("src/",)),
    )
    return Case(**{**case, **changes})


def _outcome(*added: str, paths: tuple[str, ...] = (_TEST,), **changes) -> engine_mod.RoundOutcome:
    patch = "\n".join([f"--- a/{paths[0]}", f"+++ b/{paths[0]}", "@@ -1 +1,3 @@", " test {a} {", *(f"+{line}" for line in added), ""])
    candidate = FixCandidate(action=CandidateAction.PATCH, patch=patch, changed_paths=paths)
    return engine_mod.RoundOutcome(candidate, applied=patch, **changes)


def test_what_the_agent_hands_back_is_held_to_what_the_review_asked_for() -> None:
    expect = _case().expect

    assert replay_mod.judge(expect, _outcome("    wait_for_process_exit $pid")) == ()
    assert replay_mod.judge(expect, _outcome("    wait_for_condition 50 100 {![is_alive $pid]} else {fail x}")) == (
        "It does not add `wait_for_process_exit`.", "It adds `![is_alive`.",
    )
    assert replay_mod.judge(expect, _outcome("    wait_for_process_exit $pid", paths=("src/server.c", _TEST))) == (
        "It changes `src/server.c`.",
    )
    assert replay_mod.judge(Expect(touches=("src/",)), _outcome("    after 1")) == ("It does not change `src/`.",)
    # A patch the checks sent back did not get as far as the review's own point.
    sent_back = _outcome("    wait_for_process_exit $pid", feedback="Your patch adds a fixed sleep.\n\nThe tree was kept.")
    assert replay_mod.judge(expect, sent_back) == ("Code sent it back: Your patch adds a fixed sleep.",)
    # Where the review asked for no change, a patch is the shortfall.
    assert replay_mod.judge(Expect(action="refuse"), _outcome("    after 1")) == ("It chose `patch`, not `refuse`.",)
    refusal = engine_mod.RoundOutcome(FixCandidate(action=CandidateAction.REFUSE, summary="Unstable needs none."))
    assert replay_mod.judge(Expect(action="refuse"), refusal) == ()


def test_a_release_branchs_failure_is_replayed_as_the_fix_made_on_the_default_branch() -> None:
    task = replay_mod.task_for(_case())

    assert task.policy is FixPolicy.GENERAL
    assert task.failure.base_branch == "unstable" and task.failure.head_sha == _SHA and task.failure.job_id == 9
    assert task.target.kind is TargetKind.DRAFT_PR and task.target.expected_sha == _SHA
    assert "It failed on release branch `9.2`" in task.failure.description

    # A failure of the default branch itself is fixed where it failed.
    own = replay_mod.task_for(_case(branch="unstable", onto="", release_fix=""))
    assert own.failure.base_branch == "unstable" and own.policy is FixPolicy.GENERAL and not own.failure.description


@pytest.fixture(autouse=True)
def _approving_review(monkeypatch):
    """The fix job's reviewer approving what it is given, where a test does not bring its own."""
    monkeypatch.setattr(replay_mod, "review_candidate", lambda *_a, **_k: (True, "It removes the cause."))


@pytest.fixture
def _clone(tmp_path, monkeypatch):
    """A checkout for the case in place of a clone, and what the agent is told there."""
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init")
    git(repo, "config", "user.name", "Test")
    git(repo, "config", "user.email", "test@example.com")
    Path(repo, _TEST).parent.mkdir(parents=True)
    Path(repo, _TEST).write_text("test {a} {\n}\n", encoding="utf-8")
    git(repo, "add", "-A")
    git(repo, "commit", "-m", "unstable")

    @contextmanager
    def checkout(task, repo_dir=""):
        yield str(repo), git(repo, "rev-parse", "HEAD")

    monkeypatch.setattr(replay_mod, "checkout", checkout)
    established: list = []
    monkeypatch.setattr(replay_mod, "_establish", lambda _task, _repo, tests, *_a, **_k: (
        established.append(tests) or FixContext(guide="the guide"), None,
    ))
    return established


def _agent(seen: dict, text: str):
    def agent(task, repo_dir, job_log, feedback="", timeout=0, context=None):
        seen.update(task=task, job_log=job_log, context=context, timeout=timeout)
        with Path(repo_dir, _TEST).open("a", encoding="utf-8") as test:
            test.write(text)
        return FixCandidate(
            action=CandidateAction.PATCH, title="Wait for the server to exit", root_cause="r", reasoning="w",
            changed_paths=(_TEST,), server_behaviour="The server exits when it says it does.",
        )

    return agent


def test_a_case_is_given_to_the_agent_once_as_a_fix_job_gives_it(_clone) -> None:
    seen: dict = {}

    case = _case(tests=(FailedTest("a", _TEST),))
    result = replay_mod.replay(case, "the log", _agent(seen, "wait_for_process_exit $pid\n"))

    assert result.result == "met" and not result.short and result.title == "Wait for the server to exit"
    assert result.changed_paths == (_TEST,) and "+wait_for_process_exit $pid" in result.patch
    # The log, the guide and the release branch's fix are what a fix job's session is given.
    assert seen["job_log"] == "the log" and seen["context"].guide == "the guide"
    assert seen["context"].release_fix == "The fix made on `9.2`" and seen["task"].failure.base_branch == "unstable"
    # The log names no test, so the ones the release branch's fix was run with stand in, as in a fix job.
    assert _clone == [(FailedTest("a", _TEST),)]

    # The checks on a patch run too: one they send back does not meet its case.
    result = replay_mod.replay(_case(), "the log", _agent({}, "# one\n# two\n# three\n# four\nwait_for_process_exit $pid\n"))
    assert result.result == "not met" and result.short[0].startswith("Code sent it back: Your patch adds a comment of 4")

    # As in a fix job, where that costs no round: the author is told, and what it then hands back is what is judged.
    def shortens(task, repo_dir, job_log, *, feedback="", **_kwargs):
        git(Path(repo_dir), "checkout", "--", _TEST)
        comment = "# one\n" if feedback else "# one\n# two\n# three\n# four\n"
        return _agent({}, comment + "wait_for_process_exit $pid\n")(task, repo_dir, job_log, feedback=feedback, **_kwargs)

    assert replay_mod.replay(_case(), "the log", shortens).result == "met"


def test_a_case_may_name_the_tests_whose_blocks_the_patch_has_to_change(tmp_path, _clone) -> None:
    """Three patches put the helper in the failing test alone, and a check on its name met them."""
    repo = tmp_path / "repo"
    Path(repo, _TEST).write_text("".join(f"test {{{name}}} {{\n}}\n\n" for name in "abcd"), encoding="utf-8")
    git(repo, "commit", "-qam", "four tests")
    case = _case(expect=Expect(adds=("wait_for_process_exit",), changes_tests=tuple(FailedTest(name, _TEST) for name in "abcd")))

    def waits_in(*names: str):
        def agent(task, repo_dir, job_log, feedback="", timeout=0, context=None):
            path = Path(repo_dir, _TEST)
            text = path.read_text(encoding="utf-8")
            for name in names:
                text = text.replace(f"test {{{name}}} {{\n", f"test {{{name}}} {{\n    wait_for_process_exit $pid\n")
            path.write_text(text, encoding="utf-8")
            return FixCandidate(action=CandidateAction.PATCH, title="t", root_cause="r", reasoning="w", changed_paths=(_TEST,),
                                server_behaviour="The server exits when it says it does.")

        return agent

    def and_in_the_others(edit: str):
        def agent(task, repo_dir, job_log, feedback="", timeout=0, context=None):
            made = waits_in("a")(task, repo_dir, job_log)
            path = Path(repo_dir, _TEST)
            text = path.read_text(encoding="utf-8")
            for name in "bcd":
                text = text.replace(f"test {{{name}}} {{\n", f"test {{{name}}} {{\n    {edit}\n")
            path.write_text(text, encoding="utf-8")
            return made

        return agent

    one = replay_mod.replay(case, "the log", waits_in("a"))
    git(repo, "checkout", "--", _TEST)
    commented = replay_mod.replay(case, "the log", and_in_the_others("# The server exits here."))
    git(repo, "checkout", "--", _TEST)
    other_code = replay_mod.replay(case, "the log", and_in_the_others("set pid [srv 0 pid]"))
    git(repo, "checkout", "--", _TEST)
    every = replay_mod.replay(case, "the log", waits_in(*"abcd"))

    assert one.result == "not met"
    assert one.short == tuple(f"It does not change the code of the test `{name}` in `{_TEST}`." for name in "bcd")
    # A comment in the others is not the fix in them, nor is other code there.
    assert commented.short == one.short
    assert other_code.short == tuple(
        f"The test `{name}` in `{_TEST}` does not hold `wait_for_process_exit`." for name in "bcd"
    )
    # However many tests the patch changes: a plan runs three, and a case may name more.
    assert every.result == "met" and not every.short

    # A test the patch took out, or took out with its file, is not one whose code it changed.
    def takes_out(whole_file: bool):
        def agent(task, repo_dir, job_log, feedback="", timeout=0, context=None):
            made = waits_in(*"abc")(task, repo_dir, job_log)
            path = Path(repo_dir, _TEST)
            if whole_file:
                path.unlink()
            else:
                path.write_text(path.read_text(encoding="utf-8").replace("test {d} {\n}\n\n", ""), encoding="utf-8")
            return made

        return agent

    for whole_file in (False, True):
        git(repo, "checkout", "--", _TEST)
        gone = replay_mod.replay(case, "the log", takes_out(whole_file))
        assert gone.result == "not met", whole_file
        assert f"It does not change the code of the test `d` in `{_TEST}`." in gone.short


def test_a_case_may_name_what_no_file_the_patch_changes_may_still_hold(tmp_path, _clone) -> None:
    """The review approved taking out three timeout overrides. A comment above them all was met."""
    repo = tmp_path / "repo"
    override = "start_cluster 3 0 {overrides {cluster-node-timeout 1000}} {\n}\n"
    Path(repo, _TEST).write_text(override * 3, encoding="utf-8")
    git(repo, "commit", "-qam", "three overrides")
    case = _case(expect=Expect(touches=(_TEST,), drops=("cluster-node-timeout 1000",)))

    def edits(old: str, new: str, count: int):
        def agent(task, repo_dir, job_log, feedback="", timeout=0, context=None):
            path = Path(repo_dir, _TEST)
            path.write_text(path.read_text(encoding="utf-8").replace(old, new, count), encoding="utf-8")
            return FixCandidate(action=CandidateAction.PATCH, title="t", root_cause="r", reasoning="w", changed_paths=(_TEST,),
                                server_behaviour="The server exits when it says it does.")

        return agent

    commented = replay_mod.replay(case, "the log", edits("start_cluster", "# Slow under valgrind.\nstart_cluster", 1))
    git(repo, "checkout", "--", _TEST)
    one = replay_mod.replay(case, "the log", edits(" {overrides {cluster-node-timeout 1000}}", "", 1))
    git(repo, "checkout", "--", _TEST)
    every = replay_mod.replay(case, "the log", edits(" {overrides {cluster-node-timeout 1000}}", "", 3))

    assert commented.short == one.short == (f"`{_TEST}` still holds `cluster-node-timeout 1000`.",)
    assert every.result == "met"


def test_a_refusal_may_have_to_give_the_commit_the_review_named_as_why() -> None:
    """A refusal that never named the commit it rests on was met as a refusal."""
    expect = Expect(action="refuse", unaffected_since="301b6cde1c2d737827ce61817633efd5752ae172")

    def refusal(since: str) -> engine_mod.RoundOutcome:
        return engine_mod.RoundOutcome(FixCandidate(
            action=CandidateAction.REFUSE, unaffected="Unstable bumps the epoch on a tie.", unaffected_since=since,
        ))

    short = ("It does not give `301b6cde1c2d` as why the default branch does not fail.",)
    assert replay_mod.judge(expect, refusal("")) == short
    assert replay_mod.judge(expect, refusal("301b6c")) == short
    assert replay_mod.judge(expect, refusal("152c53f53a91")) == short
    assert replay_mod.judge(expect, refusal("301b6cde1c2d")) == ()


def test_a_case_without_its_log_is_expired_and_a_session_that_dies_fails_only_its_case(_clone) -> None:
    assert replay_mod.replay(_case(open=True), "", lambda *_a, **_k: pytest.fail("no session starts")) == Replayed(
        "6067", "expired", open=True,
    )

    def dies(*_args, **_kwargs):
        raise RuntimeError("the model is unavailable")

    assert replay_mod.replay(_case(), "the log", dies) == Replayed("6067", "failed", ("the model is unavailable",))


def test_every_case_on_file_names_a_commit_and_asks_for_something() -> None:
    cases = replay_mod._chosen([])
    failures = [case for case in cases if isinstance(case, Case)]
    reviews = [case for case in cases if isinstance(case, Reviewed)]

    assert len({case.name for case in cases}) == len(cases) and len(failures) >= 25 and len(reviews) >= 20
    for case in cases:
        assert SHA_RE.fullmatch(case.sha) and len(case.sha) == 40 and case.run_id and case.job_id and case.why
        assert not case.tested or (SHA_RE.fullmatch(case.tested) and case.tested != case.sha)
    for case in failures:
        assert bool(case.onto) == bool(case.release_fix)
        assert case.expect != Expect(), f"{case.name} would be met by any patch"
        assert case.kind in replay_mod.CLASSES, case.name
        # A pull request the case shows comes with its diff, and the one to name is one of those shown.
        shown = replay_mod.recorded(case)
        assert all(fix.title and fix.diff for fix in shown), case.name
        assert (case.kind == "duplicate") == bool(shown), case.name
        assert not case.expect.open_fix or case.expect.open_fix in {fix.number for fix in shown}, case.name
        # A detector issue records one test, or a job that failed without one.
        assert not case.issue or (not case.onto and len(case.tests) <= 1), case.name
    # Every class has cases to count, and the one a check was written for has the most that history holds.
    kinds = [case.kind for case in failures]
    assert all(kinds.count(kind) >= 3 for kind in replay_mod.CLASSES) and kinds.count("neighbours") >= 4
    # Shown a pull request, a session that always declines would meet every case that only asks it to.
    duplicates = [case for case in failures if case.kind == "duplicate"]
    assert any(case.expect.action == "patch" for case in duplicates) and any(case.expect.open_fix for case in duplicates)
    for case in reviews:
        assert replay_mod.RECORDED.joinpath(f"{case.name}.diff").read_text(encoding="utf-8").startswith("diff --git ")
        assert case.verdict in ("approve", "reject") and case.root_cause and case.reasoning
        # A rejection is held to what the maintainers named, and an approval to nothing more.
        assert bool(case.names) == (case.verdict == "reject"), case.name
        assert all(re.compile(pattern) for pattern in case.names)
    verdicts = [case.verdict for case in reviews]
    assert min(verdicts.count("approve"), verdicts.count("reject")) >= 9
    # No file is recorded that no case reads.
    read = {f"{case.name}.diff" for case in reviews} | {
        f"{case.name}-{fix.number}.diff" for case in failures for fix in case.open_fixes
    } | {f"{case.job_id}.history.json" for case in failures}
    assert {path.name for path in replay_mod.RECORDED.iterdir()} == read
    with pytest.raises(SystemExit, match="no such case: 1"):
        replay_mod._chosen(["1"])
    # By class, as a run of one class asks for them: the reviewed patches are a class of their own.
    assert {replay_mod._kind(case) for case in replay_mod._chosen([], ["neighbours"])} == {"neighbours"}
    assert replay_mod._chosen([], ["review"]) == tuple(reviews)


def test_a_run_fails_on_a_case_that_turned_and_not_on_an_open_one(tmp_path, monkeypatch, capsys) -> None:
    results = {"6003": Replayed("6003", "met"), "6062": Replayed("6062", "not met", ("It adds `debug sleep`.",), open=True)}
    monkeypatch.setattr(replay_mod, "replay", lambda case, _log, **_k: results[case.name])
    out = tmp_path / "replay.json"

    assert replay_mod.main(["run", "--logs", str(tmp_path), "--out", str(out), "--case", "6003", "--case", "6062"]) == 0
    table = capsys.readouterr().out
    assert "| 6003 |  | met |  |  |" in table and "| 6062 |  | not met (open) |  | It adds `debug sleep`. |" in table
    assert '"result": "not met"' in out.read_text(encoding="utf-8")

    results["6003"] = Replayed("6003", "not met", ("It does not change `src/`.",))
    assert replay_mod.main(["run", "--logs", str(tmp_path), "--out", str(out), "--case", "6003"]) == 1
    # A case with no log was not tried, and a run that tried nothing has not passed.
    results["6003"] = Replayed("6003", "expired")
    assert replay_mod.main(["run", "--logs", str(tmp_path), "--out", str(out), "--case", "6003"]) == 1


# The bot's own patches as it first opened them, and what the checks on a patch make of each. The six were sent
# back by their reviewers for what the check names; the two were approved as they were, and have to keep passing.
_REVIEWED = {
    "6006": "a comment of 4 lines", "6012": "a comment of 4 lines", "6035": "a comment of 4 lines",
    "6039": "a fixed sleep", "6043": "a comment of 5 lines", "6062": "a comment of 9 lines",
    "6019": "", "6071": "",
}


@pytest.mark.parametrize(("pull", "sent_back"), sorted(_REVIEWED.items()))
def test_the_checks_on_a_patch_agree_with_the_reviews_of_the_bots_own(pull, sent_back) -> None:
    patch = Path(__file__).with_name("fixtures").joinpath("agent_fix", "reviewed", f"{pull}.diff").read_text(encoding="utf-8")

    found = engine_mod._test_lint(patch)
    assert sent_back in found if sent_back else not found, found


def test_what_code_sends_back_before_a_build_goes_on_in_the_fix_s_own_conversation(_clone, monkeypatch) -> None:
    """A fix job keeps one conversation where it has a command to run the fix with, and so does its replay."""
    monkeypatch.setattr(replay_mod, "_establish", lambda *_a, **_k: (FixContext(guide="the guide"), object()))
    calls: list[dict] = []

    def agent(task, repo_dir, job_log, feedback="", timeout=0, context=None, session=None, checked=""):
        calls.append({"feedback": feedback, "checked": checked, "session": session.id})
        session.id = "the-conversation"
        if len(calls) == 1:
            # A fix job would run its command now. A replay runs nothing, and says so.
            return FixCandidate(action=CandidateAction.CHECK)
        comment = "# one\n" if feedback else "# one\n# two\n# three\n# four\n"
        git(Path(repo_dir), "checkout", "--", _TEST)
        with Path(repo_dir, _TEST).open("a", encoding="utf-8") as test:
            test.write(comment + ("wait_for_process_exit $pid\n" if feedback else "set x 1\n"))
        return FixCandidate(
            action=CandidateAction.PATCH, title="Wait for the server to exit", root_cause="r", reasoning="w",
            changed_paths=(_TEST,), server_behaviour="The server exits when it says it does.",
        )

    result = replay_mod.replay(_case(), "the log", agent)

    # The session asked for a run, was told none is made, answered, was sent back for its comment, and answered again.
    assert [call["session"] for call in calls] == ["", "the-conversation", "the-conversation"]
    assert calls[1]["checked"] == replay_mod._NOTHING_RUN and not calls[1]["feedback"]
    assert calls[2]["feedback"].startswith("Your patch adds a comment of 4 lines")
    # Both answers are kept: the first did not hold the helper, and the last one, which is the case's result, does.
    assert result.result == "met" and result.first == "not met"
    assert result.first_short == ("It does not add `wait_for_process_exit`.",)
    assert result.sent_back and result.sent_back[0].startswith("Your patch adds a comment of 4 lines")
    assert "+set x 1" in result.first_patch and "+wait_for_process_exit $pid" in result.patch

    # No more answers than a fix job takes for nothing: after them, one still sent back does not meet its case.
    def never_shortens(task, repo_dir, job_log, feedback="", **_kwargs):
        calls.append({"feedback": feedback})
        git(Path(repo_dir), "checkout", "--", _TEST)
        return _agent({}, "# one\n# two\n# three\n# four\nwait_for_process_exit $pid\n")(task, repo_dir, job_log)

    del calls[:]
    result = replay_mod.replay(_case(), "the log", never_shortens)
    # What is written again costs no round, and then each answer does, as in a fix job.
    answers = engine_mod.MAX_REWORDINGS + engine_mod.MAX_ROUNDS
    assert len(calls) == answers and len(result.sent_back) == answers
    assert result.result == "not met" and result.short[0].startswith("Code sent it back: Your patch adds a comment")
    # Its first answer is judged as the patch it was: only its comment was in the way.
    assert result.first == "met"


def _writes(*texts: str, calls: list | None = None):
    """An agent whose answers hold ``texts`` in turn, each in place of the one before; the last one from then on."""
    seen = calls if calls is not None else []

    def agent(task, repo_dir, job_log, feedback="", timeout=0, context=None, session=None, checked=""):
        seen.append({"feedback": feedback, "session": session.id if session else None, "checked": checked})
        if session is not None:
            session.id = session.id or f"conversation-{len(seen)}"
        git(Path(repo_dir), "checkout", "--", _TEST)
        return _agent({}, texts[min(len(seen), len(texts)) - 1])(task, repo_dir, job_log)

    return agent


def test_the_answer_the_review_approved_is_the_one_held_to_the_case(_clone, monkeypatch) -> None:
    """A fix job's review reads each answer and sends back what it turns down, and so does a replay's."""
    monkeypatch.setattr(replay_mod, "_establish", lambda *_a, **_k: (FixContext(guide="the guide"), object()))
    calls: list[dict] = []
    read: list[FixCandidate] = []

    def review(candidate, repo_dir, job_log, *, context, timeout):
        read.append(candidate)
        if "wait_for_process_exit" in candidate.patch:
            return True, "It waits for the exit."
        return False, "A sleep hides the race."

    result = replay_mod.replay(_case(), "the log", _writes("set x 1\n", "wait_for_process_exit $pid\n", calls=calls), review)

    # The patch that was turned down went back with why, in the conversation that wrote it, its edits still there.
    assert [call["session"] for call in calls] == ["", "conversation-1"]
    assert calls[1]["feedback"].startswith("A reviewer rejected the patch: A sleep hides the race.")
    assert calls[1]["feedback"].endswith(engine_mod._KEPT_TREE)
    # The reviewer is told that nothing was run, where nothing was.
    assert read[0].verification == replay_mod._NOT_BUILT and "+set x 1" in read[0].patch
    assert result.result == "met" and result.first == "not met"
    assert result.reviews == ("reject: A sleep hides the race.", "approve: It waits for the exit.")
    assert result.sent_back == ("A reviewer rejected the patch: A sleep hides the race.",)

    # An answer the review never approves is no fix, whatever its last one holds.
    del calls[:]
    never = replay_mod.replay(
        _case(), "the log", _writes("wait_for_process_exit $pid\n", calls=calls), lambda *_a, **_k: (False, "No."),
    )
    assert len(calls) == engine_mod.MAX_ROUNDS and never.first == "met"
    assert never.result == "not met" and never.short == ("A reviewer rejected the patch: No.",)


def test_a_rejected_diagnosis_starts_a_new_conversation_on_a_clean_tree(_clone, monkeypatch) -> None:
    monkeypatch.setattr(replay_mod, "_establish", lambda *_a, **_k: (FixContext(guide="the guide"), object()))
    calls: list[dict] = []
    trees: list[str] = []

    def agent(task, repo_dir, job_log, feedback="", **kwargs):
        trees.append(git(Path(repo_dir), "status", "--porcelain"))
        return _writes("set x 1\n", "wait_for_process_exit $pid\n", calls=calls)(task, repo_dir, job_log, feedback, **kwargs)

    verdicts = iter([(False, "The log shows the server exiting late.", replay_mod.WRONG_DIAGNOSIS), (True, "Yes.")])
    result = replay_mod.replay(_case(), "the log", agent, lambda *_a, **_k: next(verdicts))

    assert [call["session"] for call in calls] == ["", ""] and trees == ["", ""]
    assert calls[1]["feedback"].startswith("A reviewer rejected the diagnosis: The log shows the server exiting late.")
    assert calls[1]["feedback"].endswith(engine_mod._RESET_TREE)
    assert result.result == "met" and result.reviews[0].startswith("reject diagnosis: ")


def test_a_built_replay_runs_the_fix_for_the_session_and_before_its_review(_clone, monkeypatch) -> None:
    """With the means to run it, a replay runs the fix as a fix job does: when the session asks, and before the review."""
    plan = object()
    monkeypatch.setattr(replay_mod, "_establish", lambda *_a, **_k: (FixContext(guide="the guide"), plan))
    ran: list[str] = []
    monkeypatch.setattr(replay_mod, "one_run", lambda _task, given, *_a, **_k: ran.append("asked") or "It passed.")

    def passes(_task, candidate, _repo, given, run_test, _deadline, checks, **kwargs):
        assert given is plan and kwargs["once"] and kwargs["unfixed"] is None
        ran.append("before review")
        checks.append("Code ran the test once: it passed.")
        return "" if "wait_for_process_exit" in candidate.patch else "The test failed:\nits output"

    monkeypatch.setattr(replay_mod, "_passes", passes)
    calls: list[dict] = []
    read: list[FixCandidate] = []

    def agent(task, repo_dir, job_log, feedback="", checked="", **kwargs):
        if not calls and not checked:
            return FixCandidate(action=CandidateAction.CHECK)
        return _writes("set x 1\n", "wait_for_process_exit $pid\n", calls=calls)(
            task, repo_dir, job_log, feedback, checked=checked, **kwargs,
        )

    def review(candidate, *_a, **_k):
        read.append(candidate)
        return True, "Yes."

    result = replay_mod.replay(_case(), "the log", agent, review, run_test=lambda *_a: pytest.fail("the plan runs it"))

    # The session's own run, then one of each answer: the first failed and went back unread, the second was read.
    assert ran == ["asked", "before review", "before review"] and calls[0]["checked"] == "It passed."
    assert calls[1]["feedback"].startswith("The test failed:") and len(read) == 1
    assert read[0].verification == "Code ran the test once: it passed."
    assert result.result == "met" and result.sent_back == ("The test failed:",) and result.reviews == ("approve: Yes.",)


def test_a_case_shows_the_session_the_pull_requests_that_were_open_then(_clone, tmp_path, monkeypatch) -> None:
    """Yesterday's open pull request is closed today: what the session was shown is on file with the case."""
    monkeypatch.setattr(replay_mod, "RECORDED", tmp_path)
    tmp_path.joinpath("6067-41.diff").write_text("--- a/t\n+++ b/t\n@@ -1 +1 @@\n-a\n+b\n", encoding="utf-8")
    case = _case(
        kind="duplicate", open_fixes=(OpenFix(number=41, title="Wait for the server to exit"),),
        expect=Expect(action="refuse", open_fix=41),
    )
    seen: dict = {}

    def declines(number: int):
        def agent(task, repo_dir, job_log, feedback="", timeout=0, context=None):
            seen.update(task=task)
            return FixCandidate(action=CandidateAction.REFUSE, summary="Another pull request fixes it.", open_fix=number)

        return agent

    declined = replay_mod.replay(case, "the log", declines(41))
    assert declined.result == "met" and declined.said == "Open pull request 41 fixes it. Another pull request fixes it."
    # With its diff, as a fix job's plan gives it; and on the default branch's task, where a replay has its one session.
    assert seen["task"].open_fixes == (OpenFix(number=41, title="Wait for the server to exit", diff="--- a/t\n+++ b/t\n@@ -1 +1 @@\n-a\n+b\n"),)
    assert seen["task"].failure.base_branch == "unstable"
    # A refusal that names no pull request, or one it was not shown, has not said which one fixes it.
    for number in (0, 7):
        result = replay_mod.replay(case, "the log", declines(number))
        assert result.short == ("It does not name the open pull request 41 as the fix.",), number
    # Nor has a patch.
    assert replay_mod.replay(case, "the log", _agent({}, "wait_for_process_exit $pid\n")).short == (
        "It chose `patch`, not `refuse`.",
    )


def test_a_fix_written_on_a_later_commit_than_the_failed_run_tested_names_both() -> None:
    task = replay_mod.task_for(_case(branch="unstable", onto="", release_fix="", tested="a" * 40))

    assert task.failure.head_sha == "a" * 40 and task.target.expected_sha == _SHA


def test_a_failure_a_detector_issue_records_is_given_as_that_issue_s_test() -> None:
    """A job's log shows other tests failing too, each with an issue of its own: a fix job is given one."""
    own = dict(branch="unstable", onto="", release_fix="", issue=41)
    task = replay_mod.task_for(_case(**own, tests=(FailedTest("b", _TEST),)))

    assert task.failure.issue_number == 41 and task.failure.failed_tests == (FailedTest("b", _TEST),)
    assert task.failure.description == f"`b` in `{_TEST}` failed in Daily job `test-sanitizer-address`."
    # The log's other failures are left to their own issues, as in a fix job.
    log = f"[err]: a in {_TEST}\n[err]: b in {_TEST}\n"
    assert engine_mod.failed_tests(task, log) == (FailedTest("b", _TEST),)
    assert engine_mod.failed_tests(replay_mod.task_for(_case(branch="unstable", onto="", release_fix="")), log) == (
        FailedTest("a", _TEST), FailedTest("b", _TEST),
    )
    # A test client that timed out names a file alone, and a job that failed outside any test names none.
    whole = replay_mod.task_for(_case(**own, tests=(FailedTest("", _TEST),)))
    assert whole.failure.failed_tests == (FailedTest("", _TEST),) and "timed out" in whole.failure.description
    job = replay_mod.task_for(_case(**own))
    assert job.failure.failed_tests == () and "failed without a recorded test failure" in job.failure.description


def test_the_clone_s_default_branch_is_put_back_at_the_case_s_commit(tmp_path) -> None:
    """The maintainers' own fix, merged since, would be found as an existing fix and shown to the session."""
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-b", "unstable")
    git(repo, "config", "user.name", "Test")
    git(repo, "config", "user.email", "test@example.com")
    then = commit(repo, "tests/unit/a.tcl", "test {a} {\n}\n", "the failing test")
    since = commit(repo, "tests/unit/a.tcl", "test {a} {\n    wait_for_it\n}\n", "Fix flaky test a")
    git(repo, "update-ref", "refs/remotes/origin/unstable", since)
    git(repo, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/unstable")
    git(repo, "checkout", "-q", "--detach", then)

    replay_mod._as_it_was(str(repo), then)

    assert git(repo, "rev-parse", "origin/unstable") == then
    # A clone with no default branch to read is left as it is.
    git(repo, "symbolic-ref", "--delete", "refs/remotes/origin/HEAD")
    replay_mod._as_it_was(str(repo), since)
    assert git(repo, "rev-parse", "origin/unstable") == then


_FIX = "diff --git a/tests/unit/shutdown.tcl b/tests/unit/shutdown.tcl\n--- a/tests/unit/shutdown.tcl\n+++ b/tests/unit/shutdown.tcl\n@@ -1,2 +1,3 @@\n test {a} {\n+    wait_for_process_exit $pid\n }\n"


def _reviewed(**changes) -> Reviewed:
    case = dict(
        name="review-6067", why="Asked for the helper in every test.", repo="valkey-io/valkey", sha=_SHA, run_id=7,
        job_id=9, job_name="test-sanitizer-address", branch="9.2", onto="unstable", verdict="reject",
        names=("other tests", "every test"), title="Wait for the server to exit", root_cause="The server is exiting.",
        reasoning="Wait for it.", validation="Not run.", verification="- It passed 40 loops.",
    )
    return Reviewed(**{**case, **changes})


def test_a_reviewed_patch_is_given_to_the_fix_job_s_reviewer_as_its_author_handed_it_over(_clone, tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(replay_mod, "RECORDED", tmp_path)
    tmp_path.joinpath("review-6067.diff").write_text(_FIX, encoding="utf-8")
    seen: dict = {}

    def reviewer(verdict: tuple):
        def review(candidate, repo_dir, job_log, *, context, timeout):
            seen.update(candidate=candidate, job_log=job_log, context=context, tree=Path(repo_dir, _TEST).read_text(encoding="utf-8"))
            # Each replay has a clone of its own: the one the tests share is put back for the next.
            git(Path(repo_dir), "checkout", "--", _TEST)
            return verdict

        return review

    rejected = replay_mod.review(_reviewed(), "the log", reviewer((False, "The other tests have the same race.")))

    # The fix is in the tree the reviewer reads, and its author's account and code's checks come with it.
    assert "wait_for_process_exit $pid" in seen["tree"] and seen["job_log"] == "the log" and seen["context"].guide == "the guide"
    candidate = seen["candidate"]
    assert candidate.action is CandidateAction.PATCH and candidate.changed_paths == (_TEST,)
    assert "+    wait_for_process_exit $pid" in candidate.patch
    assert (candidate.title, candidate.root_cause, candidate.reasoning, candidate.validation, candidate.verification) == (
        "Wait for the server to exit", "The server is exiting.", "Wait for it.", "Not run.", "- It passed 40 loops.",
    )
    assert rejected.result == "met" and rejected.verdict == "reject" and rejected.kind == replay_mod.SENT_BACK
    assert rejected.said == "The other tests have the same race."

    # A rejection for something the maintainers did not name sends the author elsewhere: its verdict alone agrees.
    elsewhere = replay_mod.review(_reviewed(), "the log", reviewer((False, "The comment narrates the fix.", "diagnosis")))
    assert elsewhere.result == "not met" and elsewhere.verdict == "reject diagnosis"
    assert elsewhere.short == ("It rejects, and not for what the maintainers named: The comment narrates the fix.",)
    approved = replay_mod.review(_reviewed(), "the log", reviewer((True, "")))
    assert approved.result == "not met" and approved.short == ("It approves what the maintainers sent back.",)

    # What the maintainers merged as it was is to be approved, whatever a rejection of it names.
    merged = _reviewed(verdict="approve", names=())
    assert replay_mod.review(merged, "the log", reviewer((True, "Nothing to add."))).result == "met"
    turned_down = replay_mod.review(merged, "the log", reviewer((False, "The other tests have the same race.")))
    assert turned_down.result == "not met" and turned_down.kind == replay_mod.MERGED
    assert turned_down.short[0].startswith("It rejects what the maintainers took as it was:")

    # A review that did not finish judged nothing, and one with no log was not tried.
    def dies(*_args, **_kwargs):
        raise AgentTimeout("the review ran out of time")

    assert replay_mod.review(_reviewed(), "the log", dies).result == "failed"
    assert replay_mod.review(_reviewed(), "", dies).result == "expired"


def _runs(name: str, met: int, of: int, *, first: int = 0, kind: str = "wait", verdict: str = "") -> list[Replayed]:
    return [
        Replayed(name, "met" if run < met else "not met", kind=kind, first="met" if run < first else "not met", verdict=verdict)
        for run in range(of)
    ]


def test_many_runs_are_counted_a_case_and_a_class_at_a_time(tmp_path) -> None:
    cases = (
        _case(name="a", kind="wait", why="Wait on state."), _case(name="b", kind="wait", why="Use | the helper."),
        _case(name="c", kind="server", why="Fix the server."), _reviewed(name="review-d", why="Asked for the helper."),
    )
    results = [
        *_runs("a", 2, 2, first=1), *_runs("b", 1, 2), *_runs("c", 0, 2, kind="server"),
        # The review rejected both times, once for what the maintainers named.
        *_runs("review-d", 1, 2, kind=replay_mod.SENT_BACK, verdict="reject"),
        Replayed("a", "failed", ("the model is unavailable",), kind="wait"),
    ]

    table = replay_mod.report(cases, results)

    assert "Runs that finished, a case: 2 at the fewest." in table
    assert "| a | wait | 2 | 2 | 1 | Wait on state. |" in table and "| b | wait | 2 | 1 | 0 | Use \\| the helper. |" in table
    assert "| **every wait case** |  | 4 | 3 | 1 |  |" in table and "| **every server case** |  | 2 | 0 | 0 |  |" in table
    assert "| **every case of fixes** |  | 6 | 3 | 1 |  |" in table
    # A reviewed patch: how often the review agreed in full, and how often in its verdict alone.
    assert "| review-d | review: sent back | 2 | 1 | 2 | Asked for the helper. |" in table
    assert "1 run(s) did not finish" in table

    # From a workflow run's artifacts: one replay.json a run, wherever under the directory it is.
    for number, result in enumerate(results):
        replay_mod.save(tmp_path / "ours" / f"run-{number}" / "replay.json", (result,))
    assert sorted(replay_mod.results_under(tmp_path / "ours"), key=repr) == sorted(results, key=repr)
    assert replay_mod.counted(results, {"review-d": "reject"})["a"] == Count(runs=2, met=2, first=1, unfinished=1)


def test_a_difference_between_two_branches_is_real_only_with_enough_runs_of_every_case(tmp_path, capsys) -> None:
    cases = (_case(name="a", kind="wait"), _case(name="b", kind="wait"))

    few = replay_mod.report(cases, [*_runs("a", 0, 3), *_runs("b", 3, 3)], [*_runs("a", 3, 3), *_runs("b", 3, 3)], ("base", "change"))

    assert "**No difference below is shown to be real: a case needs 6 runs on each branch, and one has 3.**" in few
    assert "| a | wait | 3 | 0 | 0 | 3 | 3 | 0 | +100 | too few runs |" in few and "real (" not in few

    enough = replay_mod.report(
        cases, [*_runs("a", 0, 6), *_runs("b", 5, 6)], [*_runs("a", 6, 6), *_runs("b", 4, 6)], ("base", "change"),
    )

    assert "No difference below" not in enough
    # Six of six against none of six is not chance. Five against four is.
    assert "| a | wait | 6 | 0 | 0 | 6 | 6 | 0 | +100 | real (p=0.00) |" in enough
    assert "| b | wait | 6 | 5 | 0 | 6 | 4 | 0 | -17 | not shown (p=1.00) |" in enough
    assert "| **every wait case** |  | 12 | 5 | 0 | 12 | 10 | 0 | +42 | not shown (p=0.09) |" in enough
    # One case run too few times on one branch, and its class and the total cannot be read either.
    mixed = replay_mod.report(
        cases, [*_runs("a", 0, 6), *_runs("b", 5, 6)], [*_runs("a", 6, 6), *_runs("b", 4, 5)], ("base", "change"),
    )
    assert "| a | wait | 6 | 0 | 0 | 6 | 6 | 0 | +100 | real (p=0.00) |" in mixed
    assert "| **every wait case** |  | 12 | 5 | 0 | 11 | 10 | 0 | +49 | too few runs |" in mixed

    assert replay_mod.chance(0, 6, 6, 6) == pytest.approx(2 / 924)
    assert replay_mod.chance(3, 6, 3, 6) == 1.0 and replay_mod.chance(0, 0, 3, 6) == 1.0

    # By hand: the two directories a workflow run's artifacts were downloaded into.
    for branch, met in (("base", 0), ("change", 6)):
        for number, result in enumerate(_runs("6067", met, 6, kind="neighbours")):
            replay_mod.save(tmp_path / branch / f"run-{number}" / "replay.json", (result,))
    assert replay_mod.main(["report", "--runs", str(tmp_path / "base"), "--against", str(tmp_path / "change")]) == 0
    assert "| 6067 | neighbours | 6 | 0 | 0 | 6 | 6 | 0 | +100 | real (p=0.00) |" in capsys.readouterr().out


def test_the_cases_of_a_run_are_listed_for_the_workflow_that_starts_one_job_each(capsys) -> None:
    assert replay_mod.main(["list", "--kind", "duplicate"]) == 0
    names = json.loads(capsys.readouterr().out)
    assert names and all(replay_mod._kind(case) == "duplicate" for case in replay_mod._chosen(names))


def test_the_bot_s_fixes_a_committer_wrote_on_are_listed_until_a_case_is_named_for_them(tmp_path, capsys) -> None:
    def item(number: int, **changes) -> dict:
        return {
            "number": number, "repo": "valkey-io/valkey", "url": f"https://example.test/pull/{number}",
            "title": f"Fix {number}", "is_pull_request": True, "opened_by_bot": True, "workflow": "CI fixes",
            "outcome": "open", "feedback": [{"kind": "review"}], **changes,
        }

    collected = {"items": [
        item(11), item(12, feedback=[], outcome="closed"),
        # Nothing to read into a case: merged as it was, a committer's own commits, another group's, an issue.
        item(13, feedback=[], outcome="merged"), item(14, feedback=[{"kind": "commit"}]),
        item(15, workflow="backports"), item(16, is_pull_request=False),
        # Read already: a failure's case, and a reviewed patch's.
        item(21), item(22),
    ]}
    cases = (_case(name="21"), _reviewed(name="review-22"))

    assert replay_mod.without_a_case(collected, cases) == [
        "https://example.test/pull/11 (open, 1 from committers): Fix 11",
        "https://example.test/pull/12 (closed, 0 from committers): Fix 12",
    ]
    path = tmp_path / "collection.json"
    path.write_text(json.dumps({"items": [item(11), item(6067)]}), encoding="utf-8")
    assert replay_mod.main(["missing", "--collected", str(path)]) == 0
    assert capsys.readouterr().out.strip() == "https://example.test/pull/11 (open, 1 from committers): Fix 11"


def test_a_job_s_log_is_downloaded_once_for_the_failure_and_the_patch_reviewed_for_it(tmp_path, monkeypatch) -> None:
    downloaded: list[int] = []

    class Client:
        def __init__(self, *_args, **_kwargs) -> None:
            pass

        def download_job_log(self, repo: str, job_id: int) -> str:
            downloaded.append(job_id)
            return f"the log of {job_id}"

    monkeypatch.setattr(replay_mod, "ArtifactClient", Client)
    monkeypatch.setattr(replay_mod, "Github", lambda **_kwargs: None)
    monkeypatch.setenv("TARGET_TOKEN", "t")
    # The failure's record in CI is read with its log, where there is a token to read it with.
    monkeypatch.setattr(replay_mod, "find_ci_history", lambda _gh, _client, failure, _tests: CiHistory(
        workflow="daily", event="schedule", branch="unstable", job=failure.job_name, caller="", tests=(), runs=(),
    ))

    assert replay_mod.main(["logs", "--logs", str(tmp_path), "--case", "6067", "--case", "review-6067"]) == 0

    job = next(case.job_id for case in replay_mod._chosen(["6067"]))
    assert downloaded == [job] and tmp_path.joinpath(f"{job}.log").read_text(encoding="utf-8") == f"the log of {job}"
    # And read by its job when the case is run.
    ran: list[str] = []
    given: list = []
    monkeypatch.setattr(replay_mod, "replay", lambda case, log, **kept: (
        given.append(kept["history"]) or ran.append(log) or Replayed(case.name, "met")
    ))
    monkeypatch.setattr(replay_mod, "review", lambda case, log: ran.append(log) or Replayed(case.name, "met"))
    out = tmp_path / "replay.json"
    assert replay_mod.main(["run", "--logs", str(tmp_path), "--out", str(out), "--case", "6067", "--case", "review-6067"]) == 0
    assert ran == [f"the log of {job}"] * 2
    assert [history.job for history in given] == ["test-sanitizer-address"]
