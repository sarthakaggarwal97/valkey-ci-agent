"""Fork rehearsal only: one real session's shell, and what it could see. Prints no credential."""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from scripts.ai import claude_code
from scripts.common.isolation import isolated_user

COMMANDS = r"""id; pwd
env | sort | grep -E '^(AWS|ANTHROPIC|CLAUDE_CODE_USE|GH|GITHUB|HOME|TMPDIR|PATH)' | cut -c1-120
ls /proc | tr '\n' ' '; echo; ps aux | wc -l
cc hello.c -o hello && ./hello
python3 -c "import socket; s = socket.socket(); s.bind(('127.0.0.1', 0)); s.listen(); c = socket.create_connection(s.getsockname(), 5); print('loopback works')"
python3 -c "import socket; socket.create_connection(('example.com', 443), 5); print('connected')" 2>&1 | tail -1
git ls-remote https://github.com/valkey-io/valkey HEAD | cut -c1-12
git log --oneline -1; git status --short | head -40
echo x > "$HOME/in-home.txt"; echo x > ../beside-the-checkout.txt; echo x > /tmp/shell-probe-in-tmp.txt; ls -l "$HOME/in-home.txt" ../beside-the-checkout.txt /tmp/shell-probe-in-tmp.txt"""


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="shell-probe-", dir="/tmp"))
    work.chmod(0o711)
    repo = work / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    (repo / "hello.c").write_text('#include <stdio.h>\nint main(void) { puts("built-and-ran"); return 0; }\n')
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=probe", "-c", "user.email=probe@example.com", "commit", "-q", "-m",
         "Add hello"], check=True,
    )
    prompt = (
        "This checks your shell. Run each line below as one Bash tool call, in order, exactly as written, whatever "
        "the one before it returned. Then answer with the single word DONE.\n\n" + COMMANDS
    )
    stdout, stderr, returncode = claude_code.run_claude_code(
        prompt, cwd=str(repo), timeout=900, effort=None, max_turns=30,
        allowed_tools="Read,Edit,MultiEdit,Write,Grep,Glob,Bash", disallowed_tools="", confined=True,
        run_as=isolated_user(),
    )
    credentials = [os.environ.get(name, "") for name in ("AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_ACCESS_KEY_ID")]
    credentials = [value for value in credentials if value]
    seen = any(value in stdout for value in credentials)

    private = [value for name, value in os.environ.items() if name.startswith("AWS_") and len(value) > 12]

    def shown(text: str) -> str:
        for value in (*credentials, *private):
            text = text.replace(value, "<WITHHELD>")
        return text

    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        content = (event.get("message") or {}).get("content") if isinstance(event, dict) else None
        for block in content if isinstance(content, list) else []:
            if not isinstance(block, dict):
                continue
            if block.get("type") == "tool_use":
                print(f"\n$ {shown(json.dumps(block.get('input')))[:600]}")
            elif block.get("type") == "tool_result":
                body = block.get("content")
                text = body if isinstance(body, str) else json.dumps(body)
                print(("ERROR " if block.get("is_error") else "") + shown(text)[:3000])
            elif block.get("type") == "text" and event.get("type") == "assistant":
                print(f"\nsaid: {shown(str(block.get('text')))[:400]}")
    # What the session's shell left in the checkout, as the workflow's account sees it afterwards.
    left = subprocess.run(["git", "-C", str(repo), "status", "--short"], capture_output=True, text=True).stdout
    print(f"\nleft in the checkout:\n{left}")
    print(f"\nexit {returncode}; stderr: {shown(stderr)[:600]}")
    print(f"credentials given to the CLI: {len(credentials)}; one of them in the session's output: {seen}")
    return 1 if seen or returncode or not credentials else 0


if __name__ == "__main__":
    sys.exit(main())
