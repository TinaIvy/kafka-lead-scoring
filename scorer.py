"""Reads leads and calls from Kafka, scores every lead, writes the scores back.

    python scorer.py                      normal start
    python scorer.py --group scorer-v2    a new group name replays ALL history

The scorer keeps a small memory of every lead and its calls. Whenever a new
lead or call arrives it recomputes that lead's score and publishes it to the
"lead-scores" topic.
"""

import argparse

from common import (
    TOPIC_CALLS,
    TOPIC_LEADS,
    TOPIC_SCORES,
    from_bytes,
    make_consumer,
    make_producer,
    now_iso,
    publish,
)
from llm import llm_adjustment, llm_enabled
from scoring import compute_score


class Scorer:
    def __init__(self, adjust=None):
        self.leads = {}
        self.calls = {}
        self.adjustments = {}
        self.adjust = adjust or (lambda lead: (0, None))

    def handle(self, topic, event):
        """Takes one event and returns the list of score events to publish."""
        if topic == TOPIC_LEADS:
            lead_id = event["lead_id"]
            self.leads[lead_id] = event
            self.adjustments[lead_id] = self.adjust(event)
            trigger = "lead"
        elif topic == TOPIC_CALLS:
            lead_id = event["lead_id"]
            known = self.calls.setdefault(lead_id, [])
            if any(c["call_id"] == event["call_id"] for c in known):
                return []  # same call delivered twice
            known.append(event)
            trigger = "call"
        else:
            return []

        lead = self.leads.get(lead_id)
        if lead is None:
            return []  # the call came before its lead; it is counted when the lead arrives

        adjustment, reason = self.adjustments.get(lead_id, (0, None))
        result = compute_score(lead, self.calls.get(lead_id, []), adjustment, reason)
        result["trigger"] = trigger
        result["scored_at"] = now_iso()
        return [result]


def run(consumer, producer, scorer, max_messages=None):
    handled = 0
    while max_messages is None or handled < max_messages:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("[scorer] consumer error: {}".format(msg.error()))
            continue
        try:
            event = from_bytes(msg.value())
        except ValueError:
            print("[scorer] skipping a message that is not valid JSON")
            continue
        for score in scorer.handle(msg.topic(), event):
            publish(producer, TOPIC_SCORES, score["lead_id"], score)
            print("[scorer] {} {} -> {} ({}) after a {}".format(
                score["lead_id"], score["name"], score["score"], score["tier"], score["trigger"]))
        handled += 1
    return handled


def main():
    parser = argparse.ArgumentParser(description="Score leads from Kafka.")
    parser.add_argument("--group", default="scorer", help="consumer group name")
    args = parser.parse_args()

    scorer = Scorer(llm_adjustment if llm_enabled() else None)
    consumer = make_consumer(args.group, [TOPIC_LEADS, TOPIC_CALLS], "earliest")
    producer = make_producer()
    print("[scorer] group '{}' is listening (AI reading of messages: {})".format(
        args.group, "on" if llm_enabled() else "off"))
    try:
        run(consumer, producer, scorer)
    except KeyboardInterrupt:
        print("[scorer] stopping")
    finally:
        consumer.close()
        producer.flush()


if __name__ == "__main__":
    main()
