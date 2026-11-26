"""One command for the demo: reset, run the k6 flash sale, verify the result."""
import sys

import reset
import verify
from stack import run_k6


def main():
    reset.main()
    print("\nStarting the flash sale...\n")
    k6_passed = run_k6()
    print()
    passed = verify.main()
    return passed and k6_passed


if __name__ == "__main__":
    sys.exit(0 if main() else 1)
