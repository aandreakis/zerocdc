from dataclasses import replace
from fractions import Fraction
import unittest

from size_pass import Scan, screen


class PassBudget(unittest.TestCase):
    def test_guide_examples(self):
        for count, width, seconds, mb in [(250_000, 20_000, 684, 8),
                                          (2_500_000, 2000, 1036, 80),
                                          (25_000_000, 2000, 9825, 800),
                                          (250_000_000, 2000, 97716, 8000),
                                          (500_000_000, 2000, 195372, 16000),
                                          (1_000_000_000, 2000, 390685, 32000)]:
            data = screen(Scan(count, width))
            self.assertEqual(data["min_start_to_start_ms"] // 1000, seconds)
            self.assertEqual(data["min_image_bytes"]["inventory"], mb * 1_000_000)

    def test_one_page_still_has_an_upper_call(self):
        scan = Scan(1, 98, bytes_per_second=10, interval_ms=1)
        self.assertEqual(scan.timing(), (Fraction(1, 10), Fraction(101, 10)))
        self.assertEqual(screen(scan)["min_projected_bytes"], 100)
        self.assertEqual(screen(scan)["logical_calls"], 2)

    def test_full_final_page_and_pause_overlap(self):
        scan = Scan(4, 8, page_rows=2, bytes_per_second=19, interval_ms=1500)
        self.assertEqual(scan.timing(), (Fraction(11, 10), Fraction(26, 10)))
        self.assertEqual(screen(scan)["min_projected_bytes"], 38)

    def test_short_last_page(self):
        scan = Scan(5, 8, page_rows=2, bytes_per_second=19, interval_ms=1)
        self.assertEqual(scan.timing()[1], Fraction(21, 10) + Fraction(10, 19))
        self.assertEqual(screen(scan)["min_projected_bytes"], 48)

    def test_each_rate_is_minimized_holding_other_fixed(self):
        scan = Scan(10, 98, page_rows=1, read_calls_per_second=11,
                    bytes_per_second=1100, interval_ms=1)
        result = screen(scan, 1)
        self.assertFalse(result["excluded_by_pacing"])
        self.assertEqual(result["min_calls_per_second_at_given_bytes"], 11)
        self.assertEqual(result["min_bytes_per_second_at_given_calls"], 1100)
        self.assertTrue(screen(replace(scan, bytes_per_second=1099), 1)["excluded_by_pacing"])
        self.assertTrue(screen(replace(scan, read_calls_per_second=10), 1)["excluded_by_pacing"])

    def test_pause_alone_can_make_both_requests_impossible(self):
        result = screen(Scan(1, 1), 60)
        self.assertTrue(result["excluded_by_pacing"])
        self.assertIsNone(result["min_calls_per_second_at_given_bytes"])
        self.assertIsNone(result["min_bytes_per_second_at_given_calls"])

    def test_digest_counts_keys_while_exact_copy_counts_bytes(self):
        wide = screen(Scan(250_000, 20_000))
        narrow = screen(Scan(250_000_000, 2_000))
        self.assertEqual(wide["excluded_storage"], ["mirror"])
        self.assertEqual(narrow["excluded_storage"], ["inventory", "mirror"])
        self.assertEqual(narrow["min_image_bytes"]["inventory"], 8_000_000_000)
        self.assertEqual(narrow["database_upper_bytes"], 178_956_970)
