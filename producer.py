"""Sends fake leads and phone calls to Kafka.

    python producer.py                 20 leads, one every 3 seconds
    python producer.py --count 0       keep going until you press Ctrl+C
    python producer.py --seed 1        same fake data every time

Everything here is invented: names, messages, numbers.
"""

import argparse
import random
import time

from common import TOPIC_CALLS, TOPIC_LEADS, make_producer, now_iso, publish

FIRST_NAMES = ["Alex", "Jordan", "Sam", "Taylor", "Morgan", "Casey", "Riley", "Jamie", "Robin", "Drew"]
LAST_INITIALS = "ABCDEFGHJKLMNPRSTW"
DOG_NAMES = ["Biscuit", "Maple", "Rocky", "Luna", "Pepper", "Mochi", "Scout", "Daisy"]

PROBLEMS = {
    "leash_pulling": "pulls hard on every walk",
    "puppy_basics": "is a new puppy and needs the basics",
    "aggression": "has started snapping at visitors",
    "separation_anxiety": "panics and destroys things when we leave",
    "barking": "barks at everything that moves",
}
URGENCY_TEXT = {
    "this_week": " We would like to start this week.",
    "this_month": " We are hoping to start within a month.",
    "just_browsing": " Just looking at options for now.",
}
DETAIL_TEXT = (
    " We have tried a few things ourselves and nothing has stuck, "
    "so we would like a proper plan and are happy to commit."
)

SOURCES = (["google_ads", "website", "facebook", "referral"], [40, 25, 20, 15])
BUDGETS = ([300, 600, 1200, 2500, 4000], [25, 30, 25, 15, 5])
URGENCIES = (["this_week", "this_month", "just_browsing"], [25, 40, 35])


def make_lead(rng, number):
    issue = rng.choice(list(PROBLEMS))
    urgency = rng.choices(*URGENCIES)[0]
    dog = rng.choice(DOG_NAMES)
    message = "{} {}. Do you have openings?".format(dog, PROBLEMS[issue])
    message += URGENCY_TEXT[urgency]
    if rng.random() < 0.4:
        message += DETAIL_TEXT
    return {
        "lead_id": "L-{:04d}".format(number),
        "created_at": now_iso(),
        "name": "{} {}.".format(rng.choice(FIRST_NAMES), rng.choice(LAST_INITIALS)),
        "source": rng.choices(*SOURCES)[0],
        "issue": issue,
        "budget_usd": rng.choices(*BUDGETS)[0],
        "urgency": urgency,
        "message": message,
    }


def plan_call_delay(rng):
    """Seconds until someone calls the lead, or None if nobody ever does."""
    roll = rng.random()
    if roll < 0.60:
        return rng.uniform(3, 15)  # quick follow-up
    if roll < 0.75:
        return rng.uniform(40, 60)  # slow follow-up
    return None  # forgotten


def make_call(rng, lead, number):
    answered = rng.random() < 0.65
    duration = rng.randint(20, 600) if answered else 0
    if answered and duration >= 120 and rng.random() < 0.6:
        outcome = "booked"
    elif answered:
        outcome = "no_booking"
    else:
        outcome = "voicemail"
    return {
        "call_id": "C-{}-{}".format(lead["lead_id"], number),
        "lead_id": lead["lead_id"],
        "called_at": now_iso(),
        "answered": answered,
        "duration_sec": duration,
        "outcome": outcome,
    }


def run(producer, count=20, interval=3.0, seed=None, clock=time.time, sleep=time.sleep):
    rng = random.Random(seed)
    pending = []  # (due_time, lead) for calls that still have to happen
    sent = 0
    next_lead_at = clock()
    while True:
        now = clock()
        if (count == 0 or sent < count) and now >= next_lead_at:
            sent += 1
            lead = make_lead(rng, sent)
            publish(producer, TOPIC_LEADS, lead["lead_id"], lead)
            print("[producer] lead {} {} ({}, ${}, {})".format(
                lead["lead_id"], lead["name"], lead["source"], lead["budget_usd"], lead["urgency"]))
            delay = plan_call_delay(rng)
            if delay is not None:
                pending.append((now + delay, lead))
            next_lead_at = now + interval

        for item in [p for p in pending if p[0] <= now]:
            pending.remove(item)
            call = make_call(rng, item[1], 1)
            publish(producer, TOPIC_CALLS, call["lead_id"], call)
            print("[producer] call for {}: {}".format(call["lead_id"], call["outcome"]))

        producer.poll(0)
        if count != 0 and sent >= count and not pending:
            break
        sleep(0.2)
    producer.flush()


def main():
    parser = argparse.ArgumentParser(description="Send fake leads and calls to Kafka.")
    parser.add_argument("--count", type=int, default=20, help="number of leads, 0 = run until Ctrl+C")
    parser.add_argument("--interval", type=float, default=3.0, help="seconds between leads")
    parser.add_argument("--seed", type=int, default=None, help="fix the random seed for repeatable data")
    args = parser.parse_args()
    producer = make_producer()
    try:
        run(producer, args.count, args.interval, args.seed)
    except KeyboardInterrupt:
        print("[producer] stopping")
        producer.flush()


if __name__ == "__main__":
    main()
