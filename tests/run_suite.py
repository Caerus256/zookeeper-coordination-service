"""Run the service tests and check for missing or repeated cases."""
import argparse
from collections import Counter
from pathlib import Path
import sys
import unittest

TESTS = Path(__file__).resolve().parent
sys.path.insert(0, str(TESTS.parent))


def test_ids(suite):
    for item in suite:
        if isinstance(item, unittest.TestSuite):
            yield from test_ids(item)
        else:
            yield item.id()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true", help="list test names without starting servers")
    parser.add_argument("--scenarios", action="store_true", help="run only the scenario suite")
    args = parser.parse_args()
    loader = unittest.TestLoader()
    start = TESTS / "scenarios" if args.scenarios else TESTS
    suite = loader.discover(str(start), top_level_dir=str(TESTS))
    if loader.errors:
        raise SystemExit("\n".join(loader.errors))

    names = list(test_ids(suite))
    if args.list:
        print("\n".join(sorted(names)))
        return 0

    manifest = (TESTS / "manifest.txt").read_text(encoding="utf-8").splitlines()
    expected = {name for name in manifest if not args.scenarios or name.startswith("scenarios.")}
    missing = expected.difference(names)
    repeated = [name for name, count in Counter(names).items() if count > 1]
    if not expected or missing or repeated:
        raise SystemExit(f"Check tests/manifest.txt. Missing {sorted(missing)}, repeated {repeated}")

    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return int(not result.wasSuccessful() or result.testsRun != len(names)
               or bool(result.skipped) or bool(result.expectedFailures))


if __name__ == "__main__":
    sys.exit(main())
