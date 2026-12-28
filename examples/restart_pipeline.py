"""Demonstrate a failed Silver write and a retry, offline in a temporary lake."""

from pathlib import Path
from tempfile import TemporaryDirectory

from thai_weather.__main__ import main as cli
from thai_weather.bronze import SAMPLE_DAY
from thai_weather.silver import hourly_path


def main() -> None:
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        args = ["run", "--sample", "--data-dir", tmp]
        # A regular file occupies the directory needed for just one city's output.
        obstacle = hourly_path(root, "chiang-mai", SAMPLE_DAY).parent
        obstacle.parent.mkdir(parents=True)
        obstacle.touch()
        print("Chiang Mai's Silver write should fail on the first attempt.", flush=True)
        if cli(args) != 1 or (root / "gold" / "weather.duckdb").exists():
            raise RuntimeError("The failed transform should have blocked publication")

        obstacle.unlink()
        print("The retry should reuse all three Bronze inputs and two Silver files.", flush=True)
        if cli(args) != 0:
            raise RuntimeError("Retry failed")
        print("Recovery complete. The temporary lake and run logs will now be removed.")


if __name__ == "__main__":
    main()
