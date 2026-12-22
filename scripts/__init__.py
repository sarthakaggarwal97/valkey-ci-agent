# CI Failure Agent scripts package

__all__ = []

# Fork rehearsal only, do not merge: reads of a failed job fall back to upstream, writes stay on the fork.
from scripts.common import rehearsal  # noqa: E402

rehearsal.install()
