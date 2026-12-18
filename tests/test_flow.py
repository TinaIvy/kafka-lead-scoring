import json
import unittest

import alerts
import producer as producer_module
import scorer as scorer_module
from common import TOPIC_CALLS, TOPIC_LEADS, TOPIC_SCORES, to_bytes
from tests.fakes import FakeBroker, FakeClock, FakeConsumer, FakeProducer


def events(broker, topic):
    return [json.loads(v.decode("utf-8")) for t, k, v in broker.log if t == topic]


class ScorerFlowTest(unittest.TestCase):
    def test_every_lead_gets_a_score_and_keys_are_lead_ids(self):
        broker = FakeBroker()
        clock = FakeClock()
        producer_module.run(FakeProducer(broker), count=15, interval=3.0, seed=7,
                            clock=clock.now, sleep=clock.sleep)

        leads = events(broker, TOPIC_LEADS)
        calls = events(broker, TOPIC_CALLS)
        self.assertEqual(len(leads), 15)

        consumer = FakeConsumer(broker, [TOPIC_LEADS, TOPIC_CALLS])
        handled = scorer_module.run(consumer, FakeProducer(broker), scorer_module.Scorer(),
                                    max_messages=len(leads) + len(calls))
        self.assertEqual(handled, len(leads) + len(calls))

        scores = events(broker, TOPIC_SCORES)
        self.assertEqual({s["lead_id"] for s in scores}, {l["lead_id"] for l in leads})
        for s in scores:
            self.assertTrue(0 <= s["score"] <= 100)
        for topic, key, value in broker.log:
            self.assertEqual(key, json.loads(value.decode("utf-8"))["lead_id"])

    def test_same_seed_gives_same_fake_data(self):
        runs = []
        for _ in range(2):
            broker = FakeBroker()
            clock = FakeClock()
            producer_module.run(FakeProducer(broker), count=5, interval=3.0, seed=3,
                                clock=clock.now, sleep=clock.sleep)
            runs.append([(l["lead_id"], l["source"], l["budget_usd"], l["message"])
                         for l in events(broker, TOPIC_LEADS)])
        self.assertEqual(runs[0], runs[1])

    def test_call_that_arrives_before_its_lead_is_counted_later(self):
        s = scorer_module.Scorer()
        call = {"call_id": "C1", "lead_id": "L-1", "answered": True, "duration_sec": 300, "outcome": "booked"}
        lead = {"lead_id": "L-1", "name": "Sam B.", "source": "website", "issue": "barking",
                "budget_usd": 300, "urgency": "just_browsing", "message": "Hi"}
        self.assertEqual(s.handle(TOPIC_CALLS, call), [])
        result = s.handle(TOPIC_LEADS, lead)[0]
        self.assertEqual(result["score"], 40)  # 10 for the source and 30 for the booked call

    def test_the_same_call_delivered_twice_is_counted_once(self):
        s = scorer_module.Scorer()
        lead = {"lead_id": "L-1", "name": "Sam B.", "source": "website", "issue": "barking",
                "budget_usd": 300, "urgency": "just_browsing", "message": "Hi"}
        call = {"call_id": "C1", "lead_id": "L-1", "answered": True, "duration_sec": 300, "outcome": "booked"}
        s.handle(TOPIC_LEADS, lead)
        self.assertEqual(len(s.handle(TOPIC_CALLS, call)), 1)
        self.assertEqual(s.handle(TOPIC_CALLS, call), [])

    def test_a_broken_message_is_skipped(self):
        broker = FakeBroker()
        broker.log.append((TOPIC_LEADS, "x", b"not json"))
        good = {"lead_id": "L-1", "name": "A B.", "source": "website", "issue": "barking",
                "budget_usd": 300, "urgency": "just_browsing", "message": "Hi"}
        broker.log.append((TOPIC_LEADS, "L-1", to_bytes(good)))
        consumer = FakeConsumer(broker, [TOPIC_LEADS])
        handled = scorer_module.run(consumer, FakeProducer(broker), scorer_module.Scorer(), max_messages=1)
        self.assertEqual(handled, 1)
        self.assertEqual(len(events(broker, TOPIC_SCORES)), 1)


class AlertFlowTest(unittest.TestCase):
    def hot_score(self, lead_id="L-1", contacted=False):
        return {"lead_id": lead_id, "name": "Alex M.", "score": 80, "tier": "hot", "contacted": contacted}

    def test_hot_lead_without_a_call_raises_one_alert(self):
        t = alerts.AlertTracker(wait_seconds=30)
        t.on_score(self.hot_score(), now=0)
        self.assertEqual(t.due(now=29), [])
        self.assertEqual(len(t.due(now=31)), 1)
        self.assertEqual(t.due(now=100), [])  # only once

    def test_answered_call_cancels_the_alert(self):
        t = alerts.AlertTracker(wait_seconds=30)
        t.on_score(self.hot_score(), now=0)
        t.on_call({"lead_id": "L-1", "answered": True}, now=10)
        self.assertEqual(t.due(now=60), [])

    def test_unanswered_call_does_not_cancel_the_alert(self):
        t = alerts.AlertTracker(wait_seconds=30)
        t.on_score(self.hot_score(), now=0)
        t.on_call({"lead_id": "L-1", "answered": False}, now=10)
        self.assertEqual(len(t.due(now=60)), 1)

    def test_warm_lead_never_alerts(self):
        t = alerts.AlertTracker(wait_seconds=30)
        t.on_score({"lead_id": "L-2", "name": "B", "score": 50, "tier": "warm", "contacted": False}, now=0)
        self.assertEqual(t.due(now=500), [])

    def test_alert_loop_reads_kafka_messages(self):
        broker = FakeBroker()
        broker.log.append((TOPIC_SCORES, "L-1", to_bytes(self.hot_score())))
        consumer = FakeConsumer(broker, [TOPIC_SCORES, TOPIC_CALLS])
        clock = FakeClock(start=0, step_per_call=10)
        shown = []
        raised = alerts.run(consumer, alerts.AlertTracker(30), clock=clock.now,
                            max_polls=8, show=shown.append)
        self.assertEqual(len(raised), 1)
        self.assertIn("Alex M.", shown[0])


if __name__ == "__main__":
    unittest.main()
