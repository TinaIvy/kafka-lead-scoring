# Kafka lead scoring demo

A small, runnable example of an event-driven lead scoring pipeline built on Apache Kafka.
A lead comes in, a phone call happens, and each event updates the lead's score in near real time.
When a hot lead has not been reached, an alert is raised.

It is modelled on a real problem in sales and marketing: connecting lead data, call outcomes and
follow-up speed. **All data in this project is fake.** No customer data is used anywhere.

Built with AI assistance (Claude).

## How it works

```mermaid
flowchart LR
    P["producer.py<br/>fake leads and calls"] -->|leads| K[("Kafka")]
    P -->|calls| K
    K -->|leads + calls| S["scorer.py<br/>scores every lead"]
    S -->|lead-scores| K
    K -->|lead-scores + calls| A["alerts.py<br/>hot lead not reached?"]
    A --> T["Alert in the terminal"]
```

| Program | Reads | Writes | What it does |
| --- | --- | --- | --- |
| `producer.py` | nothing | `leads`, `calls` | Sends fake leads and phone calls |
| `scorer.py` | `leads`, `calls` | `lead-scores` | Scores each lead and re-scores it when a call arrives |
| `alerts.py` | `lead-scores`, `calls` | terminal | Alerts when a hot lead (70+) has had no answered call for 30 seconds |

The scoring rules are plain Python in `scoring.py`: lead source, budget, urgency, the type of problem,
the length of the message, and what happened on the phone. Every score comes with a list of reasons.

Optional: `llm.py` can let Claude read the free-text message of each lead and nudge the score
by up to 15 points either way. It is off by default and falls back to the rules if anything fails.

## Run it

You need Docker Desktop and Python 3.

```bash
# 1. Start Kafka and create the three topics
docker compose up -d
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic leads
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic calls
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic lead-scores

# 2. Set up Python
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Then open three terminal windows in this folder, run `source venv/bin/activate` in each,
and start the programs in this order:

```bash
python alerts.py      # window 1
python scorer.py      # window 2
python producer.py    # window 3
```

Useful options: `python producer.py --count 0` runs until you press Ctrl+C,
`--seed 1` gives the same fake data every time, and `python alerts.py --wait 10` alerts after 10 seconds.

To turn on the Claude reading of messages:

```bash
pip install anthropic
export ANTHROPIC_API_KEY="your key"
export USE_CLAUDE=1
python scorer.py
```

## Tests

```bash
python -m unittest discover -s tests -t .
```

The tests use a small in-memory stand-in for Kafka (`tests/fakes.py`), so they run without a broker.
They cover the scoring rules, the producer-to-scorer flow, calls that arrive before their lead,
duplicate calls, broken messages, and the alert logic.

## Design notes

- **One key per lead.** Every event is keyed by the lead id, so all events of one lead go to the same
  partition and are read in order.
- **Consumer groups.** `scorer.py` and `alerts.py` read the same events independently, each in its own
  group. Adding a new reader does not touch the others.
- **Replay.** Kafka keeps the history. Start the scorer with a new group name
  (`python scorer.py --group scorer-v2`) and it re-reads and re-scores everything from the start,
  which is how you would test a new scoring rule on past data.
- **Out-of-order events.** A call can arrive before its lead. The scorer remembers it and counts it
  when the lead shows up. A call delivered twice is counted once.

## What I would change for production

- More than one partition and more than one broker, with replication
- A schema for the events (for example Avro with a schema registry) instead of loose JSON
- Exactly-once or idempotent writes, and a dead-letter topic for broken messages
- Real sources instead of the fake producer, for example webhooks from the CRM and the phone system
- Storing scores in a database for dashboards, and monitoring consumer lag
- Care with personal data: retention limits on topics, and consent for call recordings and transcripts

For the volume of a small business, a plain Postgres table is simpler and enough.
Kafka pays off with many events per second or many independent systems reading the same stream.
