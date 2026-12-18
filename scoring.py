"""Lead scoring rules.

Pure functions only: there is no Kafka in this file, so the rules are easy to
read and to test. All leads and customers in this demo are fake.
"""

from common import HOT_THRESHOLD, WARM_THRESHOLD

SOURCE_POINTS = {"referral": 20, "google_ads": 12, "website": 10, "facebook": 5}
URGENCY_POINTS = {"this_week": 25, "this_month": 15, "just_browsing": 0}
SERIOUS_ISSUES = {"aggression", "separation_anxiety"}
LONG_MESSAGE_CHARS = 120


def budget_points(budget_usd):
    if budget_usd >= 2000:
        return 25
    if budget_usd >= 1000:
        return 15
    if budget_usd >= 500:
        return 8
    return 0


def tier_for(score):
    if score >= HOT_THRESHOLD:
        return "hot"
    if score >= WARM_THRESHOLD:
        return "warm"
    return "cold"


def score_lead(lead):
    """Points from what the lead told us. Returns (points, reasons)."""
    points = 0
    reasons = []

    def add(value, why):
        nonlocal points
        if value:
            points += value
            reasons.append("+{} {}".format(value, why))

    add(SOURCE_POINTS.get(lead.get("source"), 0), "source is {}".format(lead.get("source")))
    add(budget_points(lead.get("budget_usd", 0)), "budget ${}".format(lead.get("budget_usd", 0)))
    add(URGENCY_POINTS.get(lead.get("urgency"), 0), "urgency is {}".format(lead.get("urgency")))
    if lead.get("issue") in SERIOUS_ISSUES:
        add(15, "issue needs a specialist ({})".format(lead.get("issue")))
    if len(lead.get("message", "")) >= LONG_MESSAGE_CHARS:
        add(10, "long, detailed message")
    return points, reasons


def score_calls(calls):
    """Points from what happened on the phone. Returns (points, reasons)."""
    answered = [c for c in calls if c.get("answered")]
    if any(c.get("outcome") == "booked" for c in answered):
        return 30, ["+30 a call booked an appointment"]
    if any(c.get("duration_sec", 0) >= 120 for c in answered):
        return 10, ["+10 a long conversation on the phone"]
    return 0, []


def compute_score(lead, calls, adjustment=0, adjustment_reason=None):
    """The full score event for one lead, from the lead and all its calls so far."""
    lead_points, reasons = score_lead(lead)
    call_points, call_reasons = score_calls(calls)
    reasons = reasons + call_reasons
    if adjustment:
        reasons.append("{:+d} AI read of the message: {}".format(adjustment, adjustment_reason))
    total = max(0, min(100, lead_points + call_points + adjustment))
    return {
        "lead_id": lead["lead_id"],
        "name": lead.get("name"),
        "source": lead.get("source"),
        "score": total,
        "tier": tier_for(total),
        "reasons": reasons,
        "contacted": any(c.get("answered") for c in calls),
    }
