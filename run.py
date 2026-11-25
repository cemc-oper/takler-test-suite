import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().with_name("src")))

from takler_test_suite.harness.runner import main


if __name__ == "__main__":
    sys.exit(main())
