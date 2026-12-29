# Notes

Team: Nurseiit Zhuzbay (solo)

**How to run my image:**

Open the latest green commit on `main` and copy its full SHA. Then, in this repository:

```bash
IMAGE=ghcr.io/nurseit14/cdc-lab2:<full commit SHA> docker compose up -d
curl localhost:8001/health
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
```

The nodes listen on ports 8001 (node-a), 8002 (node-b) and 8003 (node-c).

**One design decision and why:**

Everything a node sends to another node (chat, store versions, money, snapshot markers) goes through one queue
and one background thread per peer. The thread sends one numbered message at a time and repeats it until the
peer confirms it. The client never waits for the network, and nothing is lost during a cut. The receiver ignores
a number it has already handled, so a message whose confirmation was lost is not applied twice. The queue also
keeps messages in the order they were sent. The Chandy-Lamport snapshot needs this: money sent before a marker
must arrive before that marker. The cost is speed, because a link carries one message per round trip.

**One bug I had, how I found it, and a link to the commit that fixed it:**

A broken HTTP answer from a peer stopped the sending thread for that peer. `deliver` caught only `OSError`, but
Python raises `http.client.BadStatusLine` for a broken answer, and that is not an `OSError`. The thread died without
stopping the node, so later messages stayed in the queue forever. The tests did not show it, because a cut network
gives timeouts, not broken answers. It was found while reviewing `deliver`, and confirmed with a small fake peer that
answered `garbage` once: the peer got 1 request and the thread was dead. After the fix the message is sent again and
everything arrives. Fix: [754810f](https://github.com/nurseit14/cdc-lab2/commit/754810f31817238665ad394aec472bab2573af7c)
