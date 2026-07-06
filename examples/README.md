# Integration styles

Axon has three faces; pick the one that matches how you're integrating.

| You want to…                              | Use            | Template                |
|-------------------------------------------|----------------|-------------------------|
| Deploy the gateway as-is                  | **Runtime**    | `runtime-rust` + `infra/docker-compose.yml` |
| Add Axon into your own Rust service       | **Rust SDK**   | [`embed-rust/`](embed-rust/)       |
| Process messages with your own logic      | **Python SDK** | [`python-worker/`](python-worker/) |
| Connect an end client (browser/mobile/…)  | **Wire API**   | [`browser-client.html`](browser-client.html) |

The message contract shared by all of them lives in
[`../schemas/axon-event.schema.json`](../schemas/axon-event.schema.json) and the
sample frame in [`ws-message.json`](ws-message.json).
