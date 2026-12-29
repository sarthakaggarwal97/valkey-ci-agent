"""Shared text processing utilities."""

from __future__ import annotations

import re

_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*m")


def strip_ansi(text: str) -> str:
    """Remove ANSI SGR color codes from text."""
    return _ANSI_ESCAPE_RE.sub("", text)


def compact_text(value: str, limit: int) -> str:
    """Collapse whitespace and truncate one human-facing text field."""
    text = " ".join(str(value or "").split())
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 1)].rstrip() + "…"


# What GitHub acts on in a comment, a pull request's description or a commit
# message: a Markdown link or image, a URL, a mention, an HTML tag, a comment,
# processing instruction or CDATA section (``<!--``, ``<?``, ``<![CDATA[``,
# which hide what follows from the rendered text), a character entity (which
# GitHub resolves before it looks for a mention: ``&#64;user``), and a
# closing keyword before an issue reference.
_LINK_RE = re.compile(r"!?\[([^\]\n]*)\]\(([^)\s]+)[^)\n]*\)")
_ACTIVE_RE = re.compile(
    r"(?P<scheme>\b[a-z][a-z0-9+.-]*:)(?=//)"
    r"|(?P<www>\bwww)(?=\.)"
    r"|(?<![A-Za-z0-9])(?P<at>@)(?=[A-Za-z0-9])"
    r"|(?P<tag><)(?=[A-Za-z/!?])"
    # A numeric entity breaks after its ``#`` (``&#<break>64;``): broken after the ``&``, its ``#64`` would link issue 64.
    r"|(?P<entity>&#?)(?=[A-Za-z0-9])"
    # A link _LINK_RE does not read as one: a space before its destination, brackets in its text, or a
    # reference with its definition somewhere else.
    r"|(?P<text>\])(?=[(\[:])"
    r"|(?P<closes>\b(?:clos(?:e[sd]?|ing)|fix(?:e[sd]|ing)?|resolv(?:e[sd]?|ing)):?\s+(?:(?:[\w.-]+/[\w.-]+)?#|GH-))(?=\d)",
    re.IGNORECASE,
)
# Invisible, and enough to keep GitHub from reading what follows as part of the same token.
_BREAK = "\u200b"

# A pointer to Redis's sources: a reference to one of its repositories (``redis/redis#123``), or a URL into
# them or its sites. Valkey forked from Redis, and those who work on Valkey do not read what Redis has
# published since: nothing the bot writes points there, whatever the text it was handed did. The commit a
# change came from is named by its hash in Valkey's own history.
_REDIS_OWNER = r"(?:redis(?:labs\w*|json|bloom|timeseries|graph|ai|gears|-stack)?|redisearch)"
# A reference is complete in itself: it alone is replaced, whatever it is glued to.
_REDIS_REFERENCE_RE = re.compile(
    # A repository of its organisations, or where the project used to live, with what it refers to.
    rf"(?<![a-z0-9/.-])(?:{_REDIS_OWNER}/[\w.-]+|antirez/redis)(?:#{_BREAK}?\d+|@{_BREAK}?[\w.-]*\w)"
    # Its main repository by its bare name, or with a path of GitHub's under it. Not a directory of that name:
    # ``/etc/redis/redis.conf``, ``redis/redis_6379.conf``, ``redis/redis/src``.
    r"|(?<![a-z0-9/.-])(?:redis|antirez)/redis"
    r"(?:\.git\b|/(?:pull|issues|commit|blob|tree|releases)/[\w./#-]*\w)?(?![\w/*-]|\.\w)",
    re.IGNORECASE,
)
# A URL is replaced whole, to where it ends.
_REDIS_URL_RE = re.compile(
    rf"github(?:usercontent)?{_BREAK}?\.com[:/](?:repos/)?(?:{_REDIS_OWNER}|antirez/redis)(?![\w-])"
    # Any other host with the main repository in its path.
    r"|\.[a-z]{2,}/(?:[\w.@-]+/)*(?:redis|antirez)/redis(?![\w-])"
    # Its sites, under any name of theirs, and not an address at one of them.
    r"|(?<![\w@-])(?:redis\.(?:io|com)|redislabs\.com)(?![\w-]|\.\w)",
    re.IGNORECASE,
)
_REDIS_SOURCE_REMOVED = "[reference removed]"
# What a URL is read from: a run of text with no space, bracket, quote, pipe or comma in it.
_TOKEN_RE = re.compile(r"[^\s()\[\]<>\"'`|,;]+")
# One left in brackets of its own, after a word: "0123abc (redis/redis#123)" reads "0123abc".
_REDIS_SOURCE_ALONE_RE = re.compile(rf"(?<=[^\s(])[ \t]\([ \t]*{re.escape(_REDIS_SOURCE_REMOVED)}[ \t]*\)")


def defused(text: str, *, rewrite_links: bool = True) -> str:
    """``text`` with nothing in it that GitHub acts on.

    For text an agent wrote from input anyone can write, such as an issue.
    Published as it is, a mention notifies someone, a link leads anywhere,
    and "fixes #12" in a pull request's description or a commit message
    closes that issue on merge. A zero-width space after the ``@``, the
    URL's scheme, a tag's or a comment's ``<``, an entity's ``&`` (or ``&#``), a link
    text's ``]`` or the reference's ``#`` leaves the text reading the same
    and GitHub with nothing to act on. No markup is added, so none can be
    played against the text's own:
    this holds inside a code span and outside one, wherever GitHub thinks
    the span ends.

    A link is rewritten as its text and its destination, unless
    ``rewrite_links`` is off: for text that holds code someone will run,
    where ``cb[i](x)`` is a call. It then keeps its brackets and gets the
    space after its ``]``.

    A pointer to Redis's sources is taken out (:func:`without_redis_sources`).
    """
    if rewrite_links:
        text = _LINK_RE.sub(r"\1 (\2)", text)
    return _ACTIVE_RE.sub(lambda match: match[0] + _BREAK, without_redis_sources(text))


def redis_source_in(text: str) -> str:
    """The first pointer to Redis's sources in ``text``, or ""."""
    url = next((token[0] for token in _TOKEN_RE.finditer(text) if _REDIS_URL_RE.search(token[0])), "")
    reference = _REDIS_REFERENCE_RE.search(text)
    return url or (reference[0] if reference else "")


def without_redis_sources(text: str) -> str:
    """``text`` with no pointer to Redis's sources: no reference to its repositories, no URL into them or its sites.

    Each is replaced by ``[reference removed]``, so that the sentence still
    reads and does not look as if nothing was there: a URL to where it ends,
    less the full stop of the sentence it ends, and a reference by itself,
    whatever it is glued to. One in brackets of its own after a word goes
    with them. The word Redis is left: it is what Valkey is compatible with.
    """
    def removed(token: re.Match[str]) -> str:
        if not _REDIS_URL_RE.search(token[0]):
            return token[0]
        return _REDIS_SOURCE_REMOVED + token[0][len(token[0].rstrip(".:!?")):]

    text = _REDIS_REFERENCE_RE.sub(_REDIS_SOURCE_REMOVED, _TOKEN_RE.sub(removed, text))
    return _REDIS_SOURCE_ALONE_RE.sub("", text)


def redis_source_added_by(patch: str) -> str:
    """The pointer to Redis's sources that ``patch`` adds to a file, or "".

    By the lines with one that it adds to each file and takes out of it: a
    file may come out with no more of them than it went in with. A line the
    repository had, moved, indented again or with its version changed, is
    then not the patch's.
    """
    def new(first: str, added: int, taken: int) -> str:
        return first if added > taken else ""

    first, added, taken, in_hunk = "", 0, 0, False
    for line in patch.splitlines():
        header = line.startswith("diff --git ") or (not in_hunk and line.startswith(("+++ ", "--- ")))
        if header:
            if new(first, added, taken):
                return first
            first, added, taken, in_hunk = "", 0, 0, False
        elif line.startswith("@@"):
            in_hunk = True
        elif line[:1] in ("+", "-"):
            found = redis_source_in(line[1:])
            if found and line[0] == "+":
                first, added = first or found, added + 1
            elif found:
                taken += 1
    return new(first, added, taken)


# ``#12`` on its own, which GitHub links to issue 12. ``defused`` leaves it: the agent may mean that issue.
_REFERENCE_RE = re.compile(r"(?<![\w/#&])#(?=\d)")


def unlinked(text: str) -> str:
    """``text`` with no ``#12`` that links issue 12: a zero-width space after the ``#``, as :func:`defused` puts.

    For a report made in private and what is written about it in public.
    Its ``#12`` is another private report; in public it would link an
    unrelated issue of the same number, and tell that issue's readers that
    a private report 12 exists. Whether ``#12`` is a report or the twelfth
    step cannot be told, so it is left to read as it does.
    """
    return _REFERENCE_RE.sub(f"#{_BREAK}", text)


# ``#1`` to ``#99`` on its own: in a log, the first node or the ninety-ninth client far more often than an issue.
_COUNT_RE = re.compile(r"(?<![\w/#&%])#(?=(\d{1,2})(?!\w))")


def counts_unlinked(text: str, referred: frozenset[int] = frozenset()) -> str:
    """``text`` with no ``#1`` that links issue 1 where it only counts something, as "node #1" does.

    A test's log numbers its nodes, clients and replicas with a hash sign,
    and an agent that explains the failure repeats them: published, each
    links the issue of that number, and tells its readers of a change that
    has nothing to do with them. A number of one or two digits is left as a
    link only when it is in ``referred``, the numbers the task itself is
    about. Larger ones are left as they are: the agent may mean that issue
    (:func:`defused`).
    """
    return _COUNT_RE.sub(lambda match: "#" if int(match[1]) in referred else f"#{_BREAK}", text)


def undefused(text: str) -> str:
    """``text`` as it was before :func:`defused`, for where it is shown as code that nothing acts on."""
    return text.replace(_BREAK, "")
