"""One command for the demo: reset, run the k6 flash sale, verify the result."""
import subprocess
import sys

import reset
import verify
from stack import ROOT


def main():
    reset.main()
    print("\nStarting the flash sale...\n")
    k6 = subprocess.run(["docker", "compose", "run", "--rm", "k6"], cwd=ROOT)
    print()
    passed = verify.main()
    return passed and k6.returncode == 0


if __name__ == "__main__":
    sys.exit(0 if main() else 1)
