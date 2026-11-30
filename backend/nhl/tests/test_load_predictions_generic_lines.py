"""Prediction loader: the line in a p_over_<line> column name (P2.70)."""
import unittest

from backend.nhl.scripts.load_nhl_predictions_generic import parse_line_from_p_over_col


class ParseLine(unittest.TestCase):
    def test_underscore_is_the_decimal_point(self):
        for name, line in (("p_over_18_5", 18.5), ("p_over_30_5", 30.5), ("p_over_0_5", 0.5), ("p_over_24.5", 24.5)):
            self.assertEqual(parse_line_from_p_over_col(name), line)
        for name in ("prob_over", "p_over_", "p_over_x"):
            self.assertIsNone(parse_line_from_p_over_col(name))


if __name__ == "__main__":
    unittest.main()
