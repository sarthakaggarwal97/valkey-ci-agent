"""Run the historical note comparison and a controlled sibling-alignment experiment."""

import argparse
import hashlib
import json
import re
import sys
import urllib.request
from pathlib import Path


CONTROLLER = "05a46f48a2a4c5e74fee1ba82b3f942e040332d5"
SCRIPTS_DIGEST = "77c6e4b2b944e30061b5e9dac406e7b183a7b3fad42893e4e407b2088d293d58"
SNAPSHOTS = {
    "8.1.12": {
        "pr": 5484,
        "draft": ("7e71d994b320e93ecae7ef9311a1b4074350995c", "31f270c45e748791d0e8c1274ce354c37974220e37eb25d3ba78347c958d82d1"),
        "merged": ("38316e6c481cc6d265ab52482223c68f63f0ac30", "779ac5e0474bec07269118edf78c2caa0726ae5eb1ca31661f8ff602fd16c400"),
    },
    "8.0.13": {
        "pr": 5486,
        "draft": ("a47e511e0df3f399e4e678e9f705aef1a590539d", "14f41a79a650e8b1f5b7e077a06ac79f561961a3e3589d08c5f93f1ff182a91a"),
        "merged": ("668bf64ed3d6b627daa5feee7341a881375e4b0f", "2aec0d75c5c1a159561135b250039d0c5b96d43d5753fd02a71f160dea264ebf"),
    },
    "9.0.8": {
        "pr": 5488,
        "draft": ("67bdda5acb7b2a07cca0a78932017358db24b28f", "b1c70e514a09fd689247fc9e26988ceb123a777260e8e3839f152df71f0c5032"),
        "merged": ("825e3b1f590984ac91c90f65059c5f235072084a", "8dc4c1f4315ee3c75ffccc9d62e2aafe372cdad3995824c9e8580890b4881d09"),
    },
}
HEADER = re.compile(r"^Valkey (\d+\.\d+\.\d+)\s+-\s+Released\b", re.MULTILINE)
# A deliberately narrow counterfactual intervention, fitted to one known family.
EXPLICIT_BUILD = re.compile(r"\bwhen built with\s+`?(USE_FAST_FLOAT=(?:yes|no))\b")


def checked_controller(path):
    digest = hashlib.sha256()
    for script in sorted((path / "scripts").rglob("*.py")):
        digest.update(script.relative_to(path).as_posix().encode() + b"\0")
        digest.update(hashlib.sha256(script.read_bytes()).digest())
    if digest.hexdigest() != SCRIPTS_DIGEST:
        raise ValueError(f"Use the controller source at {CONTROLLER}")
    sys.path.insert(0, str(path.resolve()))


def release_text(version, revision, blob_dir):
    sha, expected_digest = revision
    if blob_dir:
        data = (blob_dir / sha).read_bytes()
    else:
        url = f"https://raw.githubusercontent.com/valkey-io/valkey/{sha}/00-RELEASENOTES"
        with urllib.request.urlopen(url, timeout=30) as response:
            data = response.read()
    if hashlib.sha256(data).hexdigest() != expected_digest:
        raise ValueError(f"Changelog digest mismatch for {sha}")
    text = data.decode("utf-8")
    headings = list(HEADER.finditer(text))
    if not headings or headings[0].group(1) != version:
        raise ValueError(f"Unexpected release header at {sha}")
    return text[headings[0].start():headings[1].start() if len(headings) > 1 else None]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--controller", required=True, type=Path)
    parser.add_argument("--blobs-dir", type=Path, help="Offline 00-RELEASENOTES files named by commit SHA")
    args = parser.parse_args()
    checked_controller(args.controller)
    from scripts.release_notes import generate, prior_notes
    from scripts.release_notes.models import CategorizedBullet

    historical = []
    notes = {}
    for version, record in SNAPSHOTS.items():
        for stage in ("draft", "merged"):
            revision = record[stage]
            section = release_text(version, revision, args.blobs_dir)
            parsed = prior_notes.parse_published_notes(
                section, display_name="Valkey", release_line=version.rsplit(".", 1)[0]
            )
            for source in (4875, 5246):
                note = parsed.get(source)
                if note:
                    notes[(version, stage, source)] = note
                    historical.append({
                        "release_pr": record["pr"], "release": version, "stage": stage,
                        "sha": revision[0], "blob_sha256": revision[1], "source_pr": source,
                        "note_sha256": hashlib.sha256(note.text.encode()).hexdigest(),
                        "build_condition": EXPLICIT_BUILD.findall(note.text),
                        "canonical_command": "GET-PRIMARY-ADDR-BY-NAME" in note.text,
                        "legacy_command": "GET-MASTER-ADDR-BY-NAME" in note.text,
                    })
    if len(historical) != 10:
        raise ValueError(f"Expected five before/after pairs, got {len(historical)} bullet observations")

    precise = notes[("8.1.12", "merged", 4875)].text
    broad = notes[("9.0.8", "draft", 4875)].text
    examples = [
        ("precise_target_broad_sibling", precise, broad, "hold"),
        ("broad_target_precise_sibling", broad, precise, "hold"),
        ("same_text", precise, precise, "consistent"),
        ("style_only", precise, precise.replace("Restore acceptance of", "Accept"), "carry"),
        ("existing_platform_guard", "Improve this command on ARM", "Improve this command", "hold"),
        ("test_fixture_mentions_the_flag", "Fix sorting", "Fix sorting. A test used `USE_FAST_FLOAT=yes`", "carry"),
        ("opposite_flag_values", precise, precise.replace("USE_FAST_FLOAT=yes", "USE_FAST_FLOAT=no"), "hold"),
    ]

    def pilot_tokens(text):
        return generate.material_scope_tokens(text).union(EXPLICIT_BUILD.findall(text))

    trials = []
    for name, target, sibling, desired in examples:
        local = CategorizedBullet(pr_number=4875, author="quanyeyang", category="Bug Fixes", text=target)
        chosen = prior_notes.PriorNote(4875, sibling, local.author, "9.0", "seeded comparison")
        index = prior_notes.PriorNoteIndex({4875: chosen})
        trial = {"case": name, "expected_alignment_action": desired}
        for arm, extract in (("current", generate.material_scope_tokens), ("pilot", pilot_tokens)):
            result = prior_notes.align_wording([local], index, prs_by_number={}, scope_tokens=extract)
            if result.aligned:
                action = "carry"
            elif result.already_consistent:
                action = "consistent"
            elif result.declined and result.declined[0].needs_review:
                action = "hold"
            else:
                raise RuntimeError(f"Unexpected alignment result: {result!r}")
            trial[arm] = action
        trials.append(trial)
    print(json.dumps({"controller_sha": CONTROLLER, "scripts_sha256": SCRIPTS_DIGEST,
                      "observations": historical, "seeded_comparisons": trials}, indent=2))


if __name__ == "__main__":
    main()
