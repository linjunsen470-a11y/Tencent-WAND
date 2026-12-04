"""Allow running the cleaner via `python3 -m mps_video_cleaner`."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
