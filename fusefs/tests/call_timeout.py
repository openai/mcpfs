"""Live FUSE check of the per-call deadline (--mcpfs-timeout, MCPFS_CALL_TIMEOUT_SECS, --max-call-timeout)."""
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

BIN, PYTHON, SERVER = sys.argv[1:4]


def run(tool, *args, env=None, stdin=subprocess.DEVNULL):
    start = time.monotonic()
    result = subprocess.run([tool, *args], capture_output=True, text=True, timeout=60, stdin=stdin,
                            env=dict(os.environ, **(env or {})))
    return result, time.monotonic() - start


def main():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "mnt"
        root.mkdir()
        # Default deadline 5 s; one call may raise it up to 12 s.
        daemon = subprocess.Popen(
            [BIN, "mount", "stdio://", root, "--max-call-timeout", "12", "--", PYTHON, SERVER]
        )
        try:
            deadline = time.monotonic() + 20
            while not (root / "tools/sleep").exists():
                assert daemon.poll() is None and time.monotonic() < deadline, "mount did not start"
                time.sleep(0.05)
            sleep, echo = root / "tools/sleep", root / "tools/echo"

            # Help lists the option.
            assert "--mcpfs-timeout SECONDS" in run(sleep, "--help")[0].stdout

            # No per-call value: the 5 s daemon default stops a 10 s call.
            result, took = run(sleep, "--seconds", "10")
            assert result.returncode == 1 and "PT5S" in result.stdout, result
            assert 4.5 <= took < 7, took

            # Per-call 2 s stops the call at about 2 s.
            result, took = run(sleep, "--mcpfs-timeout", "2", "--seconds", "10")
            assert result.returncode == 1 and "PT2S" in result.stdout, result
            assert 1.5 <= took < 4, took

            # Per-call 30 s (clamped to the 12 s maximum, with a warning) lets a 10 s call pass.
            result, took = run(sleep, "--mcpfs-timeout=30", "--seconds", "10")
            assert result.returncode == 0 and result.stdout == "slept 10", result
            assert "above the mount maximum; this call uses 12 s" in result.stderr, result.stderr
            assert 9.5 <= took < 12, took

            # The env value works the same way, and the option wins over it.
            result, took = run(sleep, "--seconds", "6", env={"MCPFS_CALL_TIMEOUT_SECS": "9"})
            assert result.returncode == 0 and result.stderr == "", result
            result, took = run(sleep, "--mcpfs-timeout", "1", "--seconds", "3", env={"MCPFS_CALL_TIMEOUT_SECS": "9"})
            assert result.returncode == 1 and "PT1S" in result.stdout, result

            # The cap holds: 600 s requested, 12 s used.
            result, took = run(sleep, "--mcpfs-timeout", "600", "--seconds", "14")
            assert result.returncode == 1 and "PT12S" in result.stdout, result
            assert 11.5 <= took < 14, took

            # Bad values: exit 2 at once, no call.
            for args, env_value in [(("--mcpfs-timeout", "0"), None), (("--mcpfs-timeout=-1",), None),
                                    (("--mcpfs-timeout", "abc"), None), (("--mcpfs-timeout", "1.5"), None),
                                    (("--mcpfs-timeout",), None), (("--mcpfs-timeout", "5", "--mcpfs-timeout", "6"), None),
                                    ((), "0"), ((), "soon")]:
                env_arg = {"MCPFS_CALL_TIMEOUT_SECS": env_value} if env_value is not None else None
                result, took = run(sleep, *args, "--seconds", "1", env=env_arg)
                assert result.returncode == 2 and ("--mcpfs-timeout" in result.stderr or "MCPFS_CALL_TIMEOUT_SECS" in result.stderr), (args, env_value, result)
                assert took < 1, (args, env_value, took)

            # The option is not sent to the tool. A tool field of the same name goes in JSON or after --.
            result, _ = run(echo, "--mcpfs-timeout", "30", "--s", "x")
            assert json.loads(result.stdout) == {"s": "x"}, result
            result, _ = run(echo, '{"mcpfs-timeout": 7}')
            assert json.loads(result.stdout) == {"mcpfs-timeout": 7}, result
            result, _ = run(echo, "--", "--mcpfs-timeout=7")
            assert json.loads(result.stdout) == {"mcpfs-timeout": 7}, result
        finally:
            subprocess.run(["fusermount3", "-u", "--", root], check=False)
            try:
                daemon.wait(timeout=10)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait()


if __name__ == "__main__":
    main()
