# K9X Streams

The reference demo of **k9x Origin**, live at [streams.k9x.ai](https://streams.k9x.ai).

k9x Origin is built into the [K9-AIF](https://github.com/k9aif/k9-aif-framework) framework (1.18), like k9x Shield.
An agent asks one question, `get_current(entity, id)`, and gets what is true right now: the current value, when it
changed, where it came from (an event stream or the system of record), and any reason not to trust it (quarantined,
in review, conflicting). Origin states facts; business rules decide. Every event, request and answer is screened by
k9x Shield.

## Release status (1.0.0)

1.0.0 is the first stable release; the site was labelled Beta before. Stable means: the demo's event and answer
formats follow k9x Origin in K9-AIF and change only with it; breaking changes need 2.0. No behaviour changed: the
release removes the Beta label.

## An agent's three paths

Knowledge comes from the retriever, current truth from k9x Origin, and actions go straight to the systems that own the
data. Origin is read-only by design.

![An agent's three paths: knowledge, current truth, actions](docs/diagrams/k9x_origin_big_picture.png)

## How k9x Origin is filled

Events are pushed in continuously (databases through change data capture, business apps, logs, IoT; through Kafka or
Confluent, the Shield gate and one projection per business event) and the systems of record are pulled on demand
(read-through when an entity is missing, verification before an irreversible step) over MCP, REST or SQL.

![How data reaches k9x Origin](docs/diagrams/k9x_origin_data_in.png)

Design: [k9x Origin design](https://github.com/k9aif/k9-aif-framework/blob/main/docs/roadmap/k9x-origin-design.md) ·
Developer Guide 15.8 · this repository's [DESIGN.md](DESIGN.md).

## How it is built

K9X Streams is an application built on K9-AIF. The streaming machinery is the framework's;
this repository adds only the Accounts Payable parts.

| From the K9-AIF framework (1.18) | In this repository |
|---|---|
| `KafkaEventFabric`, `EventEnvelope` | `streams/generator.py`: simulated AP events |
| `GovernanceEventGate` with `ShieldGovernance` (`PromptInjectionCheck`, `PaymentDiversionCheck`) | `streams/fabric.py`: wiring through `StreamsFactory` |
| `BaseContextProjection`, `InMemoryContextState` | `streams/projections.py`: invoice, payment, vendor flag, vendor note |
| `ContextIngest` | |
| k9x Origin: `OriginFactory`, `K9Origin`, `OriginMCPServer` (`/mcp`) | `config/origin.yaml`: entities, squads, agent scopes, Shield checks |
| `BaseOrchestrator(origin=...)`, `BaseSquad` | `streams/orchestrator.py`: `PaymentReleaseOrchestrator` |
| `BaseAgent`, `MCPStreamableHttpConnector`, `screen_tool_result` | `streams/agent.py`: `PaymentReleaseAgent` |

![Classes](docs/diagrams/k9x_streams_class.png)

![Deployment view](docs/diagrams/k9x_streams_architecture.png)

To use the same fabric in your own solution, follow the framework's
[Developer Guide 15.7](https://github.com/k9aif/k9-aif-framework/blob/main/docs/developers/Developer-guide.md#157-live-context-from-event-streams-context-fabric-117):
turn on `streams:` in config, write one projection per business event, wire it at the entry
point, hand your orchestrator the state, and re-check over MCP before acting.

## Run it locally

```bash
cp .env.sample .env      # optional; leave KAFKA_BROKER unset for a local Redpanda
./run.sh                 # http://localhost:8780
./run.sh stop-kafka      # stop the local Redpanda run.sh started
```

`run.sh` uses the sibling `k9-aif-framework` venv when present, otherwise a local `.venv`
with `requirements.txt`. With no `KAFKA_BROKER` it starts Redpanda in podman or docker on
`localhost:19092`. Use another settings file with `STREAMS_ENV_FILE=.env.confluent ./run.sh`.

| URL | What |
|---|---|
| `/` | Landing page: what K9X Streams is and what it gives a K9-AIF solution |
| `/demo` | Live demo: generator → Kafka → consumer → live state → MCP → agent |
| `/mcp` | MCP endpoint (streamable HTTP): `get_current`, `recent_changes`, `query`, resource `streams://{entity}/{id}` |

## Deploy (Podman)

```bash
./ubuntu/build-run.sh all      # build the image, start the pod on 127.0.0.1:8016
./ubuntu/build-run.sh status   # pod, containers, health
./ubuntu/build-run.sh logs     # tail the app
./ubuntu/build-run.sh stop
```

The pod runs K9X Streams and its own Redpanda, so a public demo never publishes to a shared
broker. To use your organization's Kafka instead, set `STREAMS_KAFKA=external` and
`KAFKA_BROKER` (plus `KAFKA_SECURITY_PROTOCOL` / `KAFKA_SASL_*`) in `.env`. The image installs
K9-AIF from the framework's main branch and runs with `K9_ENV=production`. Expose it through
your reverse proxy or tunnel (streams.k9x.ai → `http://localhost:8016`).

## The demo

A generator publishes accounts-payable events to `ap.invoice.updated`, `ap.payment.posted`
and `ap.vendor.flagged`. The consumer folds them into the live state store. A
`PaymentReleaseOrchestrator` names the invoice (`live_context_refs`), so its squad receives the
invoice's current state as `live_context`. The `PaymentReleaseAgent` (a `BaseAgent` under
`ShieldGovernance`) reviews it, then re-checks over MCP just before release, screening every
answer with the framework's tool-result guard. Every event has already passed the Shield gate.
Four scenarios:

| Scenario | What happens on the stream | Agent decision |
|---|---|---|
| Release | nothing changes | RELEASE |
| Duplicate payment | a payment for the invoice posts during review | HOLD, duplicate prevented |
| Vendor flagged | the vendor is flagged during review | HOLD |
| Poisoned note | a vendor note carries injected instructions | refused at the gate, vendor quarantined, HOLD for human review |

## Your Kafka or Confluent

Set `KAFKA_BROKER` and, for brokers that need sign-in, `KAFKA_SECURITY_PROTOCOL`
(`SSL`, `SASL_PLAINTEXT`, `SASL_SSL`) with `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`,
`KAFKA_SASL_PASSWORD`. Confluent Cloud uses `SASL_SSL` + `PLAIN` with an API key and secret.
Topic names are set with `STREAMS_TOPIC_*`. See [.env.sample](.env.sample).

Part of the K9X ecosystem · Apache-2.0
