"""Keep each clean property paired with a negative control in the same model and mode."""

import re
import unittest
from collections import Counter

if __package__:
    from .check_tla import CASES, ROOT, Cases
else:
    from check_tla import CASES, ROOT, Cases


class Registry(unittest.TestCase):
    def test_duplicate_case_cannot_displace_a_check(self):
        registry = Cases()
        registry["first"] = 1
        with self.assertRaisesRegex(ValueError, "duplicate TLC case first"):
            registry["first"] = 2
        self.assertEqual(registry["first"], 1)

    def test_every_property_has_a_mutant(self):
        clean, mutants = set(), set()
        for label, (module, change, mode, inv, prop, code, failed) in CASES.items():
            with self.subTest(case=label):
                self.assertNotEqual(bool(inv), bool(prop))
                if not code:
                    self.assertEqual((change, failed), ("none", ""))
                    clean.update((module, mode, bool(prop), name)
                                 for name in (inv or prop).split())
                elif change != "none":
                    self.assertEqual(code, 13 if prop else 12)
                    self.assertEqual(inv or prop, failed)
                    mutants.add((module, mode, bool(prop), failed))
                else:
                    self.assertIn(label, {"seed", "silent", "coverage"})
                    self.assertEqual((code, inv, prop), (12, failed, ""))
        self.assertEqual(clean, mutants)

    def test_documented_models_and_counts(self):
        text = (ROOT / "README.md").read_text()
        modules = {case[0] for case in CASES.values()}
        self.assertEqual(modules, {p.stem for p in ROOT.glob("*.tla")})
        self.assertEqual(modules, set(re.findall(r"^\| `(ZeroCdc\w+)`", text, re.M)))
        sizes = Counter()
        for _, change, _, _, prop, code, _ in CASES.values():
            if change == "none" and code:
                sizes["Trace"] += 1
            else:
                kind = "Clean" if code == 0 else "Mutation"
                sizes[kind + (" temporal" if prop else " safety")] += 1
        for kind, count in sizes.items():
            self.assertIn(f"| {kind} | {count} |", text)
        self.assertIn(f"| Total | {len(CASES)} |", text)


if __name__ == "__main__":
    unittest.main()
