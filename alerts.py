"""Watches the scores and the calls, and raises an alert when a hot lead
has not had an answered call for too long.

    python alerts.py              alert after 30 seconds
    python alerts.py --wait 10    alert after 10 seconds

Start this before the producer: it only looks at new events.
"""

import argparse
import time

from common import TOPIC_CALLS, TOPIC_SCORES, from_bytes, make_consumer


class AlertTracker:
    def __init__(self, wait_seconds=30):
        self.wait_seconds = wait_seconds
        self.waiting = {}  # lead_id -> info about a hot lead nobody has reached yet
        self.contacted = set()
        self.alerted = set()

    def on_score(self, score, now):
        lead_id = score["lead_id"]
        if score.get("contacted"):
            self.contacted.add(lead_id)
            self.waiting.pop(lead_id, None)
        if lead_id in self.contacted:
            return
        if score.get("tier") == "hot":
            info = self.waiting.setdefault(lead_id, {"since": now})
            info["name"] = score.get("name")
            info["score"] = score.get("score")
        else:
            self.waiting.pop(lead_id, None)

    def on_call(self, call, now):
        if call.get("answered"):
            self.contacted.add(call["lead_id"])
            self.waiting.pop(call["lead_id"], None)

    def due(self, now):
        """Alerts that are due now. Each lead is alerted only once."""
        alerts = []
        for lead_id, info in list(self.waiting.items()):
            if lead_id not in self.alerted and now - info["since"] >= self.wait_seconds:
                self.alerted.add(lead_id)
                alerts.append({"lead_id": lead_id, "name": info.get("name"), "score": info.get("score")})
        return alerts


def run(consumer, tracker, clock=time.time, max_polls=None, show=print):
    raised = []
    polls = 0
    while max_polls is None or polls < max_polls:
        polls += 1
        msg = consumer.poll(1.0)
        now = clock()
        if msg is not None:
            if msg.error():
                show("[alerts] consumer error: {}".format(msg.error()))
            else:
                try:
                    event = from_bytes(msg.value())
                except ValueError:
                    event = None
                if event is not None:
                    if msg.topic() == TOPIC_SCORES:
                        tracker.on_score(event, now)
                    elif msg.topic() == TOPIC_CALLS:
                        tracker.on_call(event, now)
        for alert in tracker.due(now):
            raised.append(alert)
            show("[ALERT] Hot lead {} ({}), score {}, has had no answered call for {} seconds. Call them now.".format(
                alert["name"], alert["lead_id"], alert["score"], tracker.wait_seconds))
    return raised


def main():
    parser = argparse.ArgumentParser(description="Alert on hot leads nobody has reached.")
    parser.add_argument("--wait", type=int, default=30, help="seconds before an alert")
    args = parser.parse_args()

    consumer = make_consumer("alerts", [TOPIC_SCORES, TOPIC_CALLS], "latest")
    print("[alerts] listening, alert after {} seconds".format(args.wait))
    try:
        run(consumer, AlertTracker(args.wait))
    except KeyboardInterrupt:
        print("[alerts] stopping")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
