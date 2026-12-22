"""Run the unchanged factory preparation code and save its decision without publishing."""
import json
import os
from pathlib import Path

from scripts.agent_fix.ci_job import JobCommands
from scripts.agent_fix.engine import prepare_upstream
from scripts.agent_fix.models import CandidateAction, FailedTest, Failure, FixCandidate, FixPolicy, FixTarget, FixTask, TargetKind
from scripts.agent_fix.state import save
from scripts.common.logging_utils import configure_logging

configure_logging()
fixture = Path(__file__).resolve().parent
out = Path(os.environ['RUNNER_TEMP']) / 'receipt'
out.mkdir(exist_ok=True)
sha = '4e62a7a4dd4b9e6afe9fb03faebe1f9d9e7d2204'
release_sha = '45a66bfb33a11db69511b494a5344a55b5ff91ca'
job = JobCommands(build="make -j4 SERVER_CFLAGS='-Werror' USE_LIBBACKTRACE=yes", runtest='./runtest --verbose --dump-logs')
result_meta = dict(factory='4f0910f6798db7e34a261f64cc63952563a9139d', base=sha, release_sha=release_sha,
                   build=job.build, runtest=job.runtest, host='ubuntu-24.04', publication='recorded only')
(out / 'provenance.json').write_text(json.dumps(result_meta, indent=2))
repo = 'valkey-io/valkey'
failure = Failure(repo_full_name=repo, run_id=49788433166, head_sha=release_sha, job_id=153389477670,
                  job_name='test-almalinux8-jemalloc', base_branch='9.1', workflow='daily', pr_number=5866,
                  description='The failed job of the 9.1 release sweep pull request.')
target = FixTarget(kind=TargetKind.UPDATE_PR, repo_full_name='sarthakaggarwal97/valkey', base_repo_full_name=repo,
                   branch='agent/backport/sweep/9.1', expected_sha=release_sha, upstream_branch='unstable')
raw = (fixture / 'release.txt').read_text().split('\n\n')
release = FixCandidate(action=CandidateAction.PATCH, title=raw[0], root_cause=' '.join(raw[1].splitlines()),
                       reasoning=' '.join(raw[2].splitlines()), patch=(fixture/'release.patch').read_text(),
                       failing_tests=(FailedTest('del-node: Cannot delete unreachable primary with slots','tests/unit/cluster/cli.tcl'),))
result = prepare_upstream(FixTask(failure=failure, target=target, policy=FixPolicy.BACKPORT),
                          (Path(os.environ['RUNNER_TEMP'])/'original.log').read_text(), release,
                          sha=sha, job=job)
save(out/'result.json', result)
if result.upstream is not None:
    (out/'candidate.patch').write_text(result.upstream.patch)
    print('Factory produced an upstream patch:', result.upstream.title)
else:
    print('Factory returned no upstream patch:', result.upstream_refusal or result.summary or result.verification)
