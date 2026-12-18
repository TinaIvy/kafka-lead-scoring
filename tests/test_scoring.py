import unittest

from scoring import compute_score, tier_for


def lead(**changes):
    base = {
        "lead_id": "L-0001",
        "name": "Alex M.",
        "source": "website",
        "issue": "barking",
        "budget_usd": 300,
        "urgency": "just_browsing",
        "message": "Short message.",
    }
    base.update(changes)
    return base


class ScoringTest(unittest.TestCase):
    def test_cold_lead(self):
        result = compute_score(lead(), [])
        self.assertEqual(result["score"], 10)  # only the website source
        self.assertEqual(result["tier"], "cold")

    def test_hot_lead_from_a_referral_with_budget_and_urgency(self):
        result = compute_score(
            lead(source="referral", budget_usd=2500, urgency="this_week"), []
        )
        self.assertEqual(result["score"], 70)
        self.assertEqual(result["tier"], "hot")

    def test_booked_call_adds_30_points(self):
        calls = [{"call_id": "C1", "answered": True, "duration_sec": 200, "outcome": "booked"}]
        before = compute_score(lead(source="google_ads", budget_usd=1200), [])["score"]
        after = compute_score(lead(source="google_ads", budget_usd=1200), calls)["score"]
        self.assertEqual(after - before, 30)

    def test_unanswered_call_adds_nothing_and_is_not_contact(self):
        calls = [{"call_id": "C1", "answered": False, "duration_sec": 0, "outcome": "voicemail"}]
        result = compute_score(lead(), calls)
        self.assertEqual(result["score"], 10)
        self.assertFalse(result["contacted"])

    def test_score_never_goes_above_100(self):
        calls = [{"call_id": "C1", "answered": True, "duration_sec": 300, "outcome": "booked"}]
        big = lead(
            source="referral", budget_usd=4000, urgency="this_week",
            issue="aggression", message="x" * 200,
        )
        self.assertEqual(compute_score(big, calls, adjustment=15, adjustment_reason="clear")["score"], 100)

    def test_ai_adjustment_never_goes_below_zero(self):
        result = compute_score(lead(source="facebook"), [], adjustment=-15, adjustment_reason="spam")
        self.assertEqual(result["score"], 0)

    def test_tier_limits(self):
        self.assertEqual(tier_for(70), "hot")
        self.assertEqual(tier_for(69), "warm")
        self.assertEqual(tier_for(40), "warm")
        self.assertEqual(tier_for(39), "cold")


if __name__ == "__main__":
    unittest.main()
