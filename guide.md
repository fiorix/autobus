# Autobus user guide

How to set up a cluster, use it, look after it, and what to do when something goes wrong. The [README](README.md) says what Autobus is, and the [design](design.md) says how it works and why.

- [Plan the cluster](#plan-the-cluster)
- [Try it on one machine](#try-it-on-one-machine)
- [Set up a cluster](#set-up-a-cluster)
- [Keys and permissions](#keys-and-permissions)
- [Publish and read](#publish-and-read)
- [Clients in other languages](#clients-in-other-languages)
- [Look after a cluster](#look-after-a-cluster)
- [Watch a cluster](#watch-a-cluster)
- [When something goes wrong](#when-something-goes-wrong)
- [Limits](#limits)

## Plan the cluster

### How many nodes

Three numbers decide what a cluster survives.

- **Copies** (`--replication`, 1 or 3): how many nodes have to hold a record before the publisher gets its answer.
- **Storage nodes**: with three copies, three of them have to be up for anybody to publish.
- **Voters**: the nodes that decide about the cluster itself, such as which node stores what. More than half of them have to be up, or the cluster turns all clients away.

| Nodes | Copies | Voters | When one node is down | When two are down |
|---|---|---|---|---|
| 1 | 1 | 1 | nothing works until it is back | - |
| 3 | 3 | 3 | **reading goes on, publishing stops** until the node is back | nothing works |
| 4 | 3 | 3 | all goes on after a short pause | nothing works if both were voters, otherwise reading goes on |
| 5 | 3 | 5 | all goes on after a short pause | all goes on after a short pause |

**Take four nodes or more if publishing has to go on while one is down.** Three nodes keep three copies, but have no other node to take over for the one that is missing. That counts for restarts and updates too.

The pause is about five seconds after a crash, which is how long a node may be silent (`node-timeout`), and about a second when a node is stopped in order. Publishers that use [message IDs](#publish) and try again get through. Without an ID, a publisher may be told that nobody knows whether its record was stored.

An even number of voters is no safer than one voter less. Use 1, 3 or 5. Nodes that do not vote follow along and do everything else.

### What an acknowledgement means

A publisher gets its answer once every copy is **in the memory** of its node. The disks follow, usually within a second or two. So a record that was acknowledged is lost only if all nodes with a copy crash before one of them has written it. With one copy, one crash or power cut is enough. Put the copies where they do not fail together: give each node a `--zone`, such as its rack or site, and the copies go to different zones as long as there are enough.

If records are lost, nobody passes over it in silence: readers get a gap of the kind `loss` at that place.

### Machines

- **Linux**, on ext4, XFS or btrfs. A node refuses `tmpfs`, `overlayfs`, NFS, FUSE, and ext4 mounted with `data=writeback`. Autobus has been tested on ext4. Try XFS, btrfs and spinning disks with your own load first.
- **Memory:** 2 GiB for a node is a good start. The store alone can take 1.25 GiB under full load.
- **Disk:** what is published in a second, times the retention, times the copies, divided by the number of nodes, and room to spare. An example: 1 MiB/s, kept for 72 hours, with three copies on four nodes, is about 190 GiB for each node. Plan for one node less, since the others take over what it would store. Expired records go in whole files, so allow a tenth more for that. A node stops storing when less than 5 percent and 576 MiB of its disk are free, and in any case at less than 1.75 GiB.
- **Network:** every node has to reach every other one at its URL. There is no way through NAT.
- **Clock:** keep the clocks right, for instance with NTP. The timestamps of records come from them. How long records are kept does not depend on them.

### What is fixed for good

Two choices are made with `autobus init` and stay for the life of the cluster.

- `--shards` (256 unless given): every queue belongs to one shard, and a shard is written by one node at a time. 256 is right for most clusters. With many thousands, nodes have work to do even when nobody publishes, and a start of the whole cluster takes longer.
- `--max-dedup-window` (2 minutes unless given): the longest time over which a repeated message ID can ever be recognised. If you may want more than two minutes one day, say so now. The retention always has to be longer than this.

The number of copies can be changed later.

## Try it on one machine

Everything here runs without a proxy and without root. The directory must not be on `tmpfs`, which rules out `/tmp` on many systems.

```sh
cargo build --release --locked          # makes target/release/autobus
export PATH=$PWD/target/release:$PATH

autobus init --data ./n1 --advertise ws://127.0.0.1:7422 --admin-key-out ./admin.nk --replication 1
autobus run --data ./n1
```

In a second shell, in the same directory:

```sh
export PATH=$PWD/target/release:$PATH
export AUTOBUS_SERVER=ws://127.0.0.1:7422
export AUTOBUS_KEY=./admin.nk

autobus pub orders '{"id":101}'         # prints the position of the record
autobus read orders                     # prints the record
autobus read orders --follow            # waits for more, until Ctrl-C
autobus queue list
```

A queue needs no setup. It is there with its first record, and gone when its last one has expired. A name has up to 255 printable ASCII characters without spaces, `*` and `>`, and its parts are separated by dots, such as `orders.eu`. It cannot begin with `$` or `_INBOX.`.

To begin anew, stop the node with Ctrl-C and delete `./n1` and `./admin.nk`.

## Set up a cluster

This sets up four nodes, `n1.example.com` to `n4.example.com`, with three copies and three voters.

### 1. On every machine: a user, a directory and the program

```sh
sudo install -m 755 autobus /usr/local/bin/autobus
sudo useradd --system --home-dir /var/lib/autobus --shell /usr/sbin/nologin autobus
sudo install -d -o autobus -g autobus -m 700 /var/lib/autobus /etc/autobus
```

### 2. On every machine: a proxy for TLS

Autobus speaks plain HTTP on `127.0.0.1:7422`. A web server on the same machine takes the encrypted connections and hands them on. Clients and the other nodes use the same address.

With [Caddy](https://caddyserver.com/), which gets the certificate by itself:

```
n1.example.com {
    reverse_proxy 127.0.0.1:7422
}
```

With nginx:

```
map $http_upgrade $connection_upgrade {
    default upgrade;
    ''      close;
}

server {
    listen 443 ssl;
    server_name n1.example.com;
    ssl_certificate     /etc/ssl/n1.example.com.pem;
    ssl_certificate_key /etc/ssl/private/n1.example.com.key;

    location / {
        proxy_pass http://127.0.0.1:7422;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection $connection_upgrade;
        proxy_set_header Host $host;
        proxy_read_timeout 300s;
        proxy_send_timeout 300s;
        proxy_buffering off;
    }
}
```

nginx also needs enough `worker_connections`: two for each client, and about ten for each other node.

If the certificates come from a CA of your own, give every node and every client its file with `--ca` or `AUTOBUS_CA`.

Without a proxy, nodes can use `ws://` addresses and listen on the network themselves with `--listen`. Nothing is encrypted then, so do that only in a network that you trust.

### 3. On every machine: a service

`/etc/systemd/system/autobus.service`:

```ini
[Unit]
Description=Autobus node
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=10min
StartLimitBurst=3

[Service]
User=autobus
ExecStart=/usr/local/bin/autobus run --data /var/lib/autobus/data --metrics-listen 127.0.0.1:9100
Restart=on-failure
RestartSec=10s
TimeoutStopSec=2min
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

- A node that finds its disk broken ends with an error. The limit of three starts in ten minutes keeps it from trying for ever.
- A start reads all records once to check them, so with a large store it takes a while until the node listens. Do not set a time limit for the start.
- With a private CA, add `Environment=AUTOBUS_CA=/etc/autobus/ca.pem`.

### 4. On the first machine: create the cluster

```sh
sudo -u autobus autobus init --data /var/lib/autobus/data --advertise wss://n1.example.com \
  --zone zone-a --replication 3 --admin-key-out /etc/autobus/admin.nk
sudo systemctl enable --now autobus
```

`admin.nk` is the key to the whole cluster, and this is its only copy. Move it to the machine that you work from, keep a second copy in a safe place, and delete it from the server. Then, on your machine:

```sh
export AUTOBUS_SERVER=wss://n1.example.com
export AUTOBUS_KEY=$HOME/.config/autobus/admin.nk
autobus info
```

### 5. Let the others join

On your machine, make a token that lets three nodes in within an hour:

```sh
(umask 077 && autobus token create --ttl 1h --uses 3 > join.tok)
```

Copy it to the other machines as `/etc/autobus/join.tok`, readable by the user `autobus`. On each of them, with its own address and zone:

```sh
sudo -u autobus autobus join --data /var/lib/autobus/data --seed wss://n1.example.com \
  --advertise wss://n2.example.com --zone zone-b --token-file /etc/autobus/join.tok
sudo systemctl enable --now autobus
sudo rm /etc/autobus/join.tok
```

The first node calls the new one back at its address before it lets it in, so the proxy has to work by then. If a join is interrupted, run the same command again: it goes on where it was and uses up no more of the token.

### 6. Make three of them voters

```sh
autobus node list
autobus node promote 2 3
autobus info
```

`voter_nodes` has to say `1,2,3` in the end. Go from one voter to three in one step as here, since two voters are worse than one: if either is down, nothing works. From three on, change one at a time: for five voters, promote node 4, wait until `autobus info` names it, and then promote node 5.

### 7. Check

```sh
autobus node list                         # every node: active, UP yes
autobus pub test hello && autobus read test
curl -s -o /dev/null -w '%{http_code}\n' https://n2.example.com/_autobus/ready      # 200
```

Then stop one node, see that `autobus pub test again` still works, and start it again. It is better to see that now than on the day it matters.

## Keys and permissions

A client signs in with a key pair, a NATS user NKey. The file with the secret half stays with the client. The cluster knows the public half, which begins with `U`, and what it may do: `publish`, `read`, `admin`, or several of them. A permission counts for all queues.

```sh
autobus key gen --out app.nk              # prints the public key
autobus key add UBYV...WPBL --perms publish,read --name app
autobus key list
autobus key revoke UBYV...WPBL            # closes the connections of this key as well
```

- `key add` replaces all that the key could do before. Name every permission that it is to have.
- `admin` alone allows neither publishing nor reading.
- Give each application a key of its own, so that you can take one away without touching the others.
- The last admin key cannot be revoked. A key that loses `admin` takes with it the join tokens that it made.

## Publish and read

### Publish

```sh
autobus pub orders '{"id":101}'                      # one record
autobus pub orders --file invoice.pdf --header type=invoice
autobus pub orders '{"id":101}' --id order-101       # with a message ID
tail -F app.log | autobus pub logs --lines           # one record for each line
```

The answer is the position of the record, such as `7504ecd60cb307b62da376925f233eb7:1:42`. Treat it as a whole and do not take it apart. Positions of a queue only go up, but not one by one, since other queues share the numbers.

**Use a message ID whenever you may have to try again.** If a connection breaks before the answer is there, nobody can tell whether the record was stored. With the same ID you can send it again: the cluster stores it once and answers with the first position. It remembers IDs for the deduplication window, 2 minutes unless changed. `--lines` makes an ID for each line by itself.

`autobus pub` tries again by itself for 30 seconds (`--retry-timeout`), and then names the last answer that it got.

### Read

```sh
autobus read orders                                  # all that is there
autobus read orders --follow                         # and what comes
autobus read orders --since 15m                      # or --since 2026-12-28T10:00:00Z
autobus read orders --tail --follow                  # only what comes
autobus read orders --after 7504ecd60cb307b62da376925f233eb7:1:42
autobus read orders --follow --cursor-file ./orders.cursor --format jsonl
```

With `--cursor-file` the command notes how far it got, and goes on from there the next time. If it is killed between printing a record and noting it, it prints that record again: be ready to see a record twice.

Reading takes nothing away. Any number of readers can read the same queue, each at its own pace, until the records expire. The cluster does not know who has read what, and does not share the records of a queue out among several workers.

### Gaps

A reader who comes to a place where records are missing is told so.

| Gap | Meaning | What to do |
|---|---|---|
| `trimmed` | the records expired before you read them | read more often, or raise the retention |
| `loss` | acknowledged records may be lost, for instance since all copies crashed at once | find out from the publishers what is missing |
| `loss` with the reason `cluster_recovery` | the cluster was rebuilt after most voters were lost | the same |

A `loss` gap says that records may have been lost somewhere in the shard. It can show up in a queue that has lost nothing.

`autobus read` prints gaps on stderr and goes on. With `--fail-on-gap` it stops in front of a gap and exits with 6. Run it again with `--skip-gap` to go past it.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | done |
| 1 | an error that trying again does not cure |
| 2 | something is wrong with the command line |
| 3 | not possible right now, try again later |
| 4 | the key is not known or may not do this |
| 5 | nobody can tell whether the record was stored. Send it again with the same ID within the deduplication window, or look for it |
| 6 | a gap, with `--fail-on-gap` |

In scripts, add `--json` for output that is made for programs.

## Clients in other languages

Autobus speaks the NATS client protocol over WebSocket, so a NATS client library that can do both WebSocket and NKeys can publish and read. The tests use the official clients for JavaScript (`@nats-io/nats-core` 3.5) and Go (`nats.go` 1.56). Publishing works like JetStream. Reading, and everything that a JetStream consumer or stream does, works differently: see below.

### JavaScript

```js
import { headers, nkeyAuthenticator, wsconnect } from "@nats-io/nats-core";
import { readFileSync } from "node:fs";

const seed = new TextEncoder().encode(readFileSync("app.nk", "utf8").trim());
const nc = await wsconnect({
  servers: process.env.AUTOBUS_SERVER,
  authenticator: nkeyAuthenticator(seed),
});

const h = headers();
h.set("Nats-Msg-Id", "order-101");
const reply = await nc.request("orders", JSON.stringify({ id: 101 }), { headers: h, timeout: 10_000 });
const answer = reply.json();
if (answer.error) {
  throw new Error(`${answer.error.reason}, worth trying again: ${answer.error.retryable}`);
}
console.log(answer.cursor);
await nc.drain();
```

- With `wss://`, add `wssOnly: true`, so that the client also uses `wss://` for the other nodes it learns of.
- For a private CA set `NODE_EXTRA_CA_CERTS=/path/to/ca.pem`. The option `tls` does not work here.
- `jetstream(nc).publish()` works too, but drops the position (`cursor`) and rounds the number `seq`. Use `nc.request()` as above if you need the position.

### Go

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func main() {
	key, err := nats.NkeyOptionFromSeed("app.nk")
	if err != nil {
		log.Fatal(err)
	}
	nc, err := nats.Connect(os.Getenv("AUTOBUS_SERVER"), key)
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ack, err := js.Publish(ctx, "orders", []byte(`{"id":102}`), jetstream.WithMsgID("order-102"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(ack.Stream, ack.Sequence, ack.Duplicate)
}
```

- For a private CA add the option `nats.RootCAs("ca.pem")`.
- On `nats.ErrDisconnected`, `nats.ErrTimeout`, a deadline that has passed, or an answer with the code 503 or 504, send the record again **with the same message ID**.
- `jetstream.PubAck` has no field for the position. Use `nc.RequestMsg` and take `cursor` out of the JSON if you need it.

### Reading from a program

A read is one request with many answers: the records, any gaps, and a last message with the status 204 that says how many there were. **Check that number before you use any of them.** If it does not match or the last message never comes, throw the batch away and ask again from the same place.

```js
import { createInbox } from "@nats-io/nats-core";

// Reads one batch of `queue` behind the position `after`, or from the start.
export async function readBatch(nc, queue, after) {
  const inbox = createInbox();
  const sub = nc.subscribe(inbox);
  const timer = setTimeout(() => sub.unsubscribe(), 15_000);
  const ask = { batch: 100, wait_ms: 1000, ...(after && { after }) };
  nc.publish(`$AB.API.READ.${queue}`, JSON.stringify(ask), { reply: inbox });
  const items = [];
  try {
    for await (const m of sub) {
      if (m.headers?.code === 204) {
        if (Number(m.headers.get("Autobus-Batch-Count")) !== items.length) break;
        return { items, next: m.headers.get("Autobus-Next-After") };
      }
      const cursor = m.headers?.get("Autobus-Cursor");
      const gap = m.headers?.get("Autobus-Gap");
      if (!cursor && !gap) throw new Error(m.string());
      items.push(gap ? { gap } : { cursor, data: m.data });
    }
  } finally {
    clearTimeout(timer);
    sub.unsubscribe();
  }
  throw new Error("the batch was not complete: ask again from the same place");
}
```

Save `next` once you have dealt with the batch, and pass it as `after` for the next one. An empty batch is normal: it means that nothing new came within `wait_ms`. [Read](design.md#read) in the design has every field.

A record can be missing for a moment from a read that comes right after it was published, if another node answers. It is there a moment later, in its place.

## Look after a cluster

All of these commands need a key with `admin`, apart from those that only show something. Most of those that change something take `--dry-run`, which checks everything and changes nothing.

If a command answers `refused as unsafe`, it says what would go wrong. `--force` passes over that. Read the reasons first: they are nearly always right.

### See how it is

```sh
autobus info                  # settings, voters, and what is being moved
autobus node list             # every node, whether it is up, full or draining
autobus node info 2           # one node in detail
autobus shard list --stalled  # shards that wait for something. Empty is good
autobus queue info orders     # first and last position, and how many records
```

### Restart or update a node

One node at a time:

1. `sudo systemctl restart autobus`, with the new program in its place if it is an update. The node hands over its work before it ends.
2. Wait until `https://n2.example.com/_autobus/ready` answers 200 and `autobus node info 2` shows `compared: yes` and `lacking_epochs: 0`.
3. Go on with the next node. Do the voters last.

Once every node runs the new version, `autobus cluster upgrade-finalize` switches on what is new in it. Until then you can go back to the old program, and afterwards you cannot. If there is nothing to switch on, it says so.

### Add a node

As in [step 5](#5-let-the-others-join). A new node gets work bit by bit. To give it its share at once:

```sh
autobus shard rebalance
```

### Take a node out

In good order, for node 3:

```sh
autobus node demote 3         # only if it votes. Then `autobus node promote 4` for another one
autobus node drain 3          # gives its work to others
autobus node list             # wait until TO_LEAVE of node 3 is 0
```

After each change of the voters, wait until `autobus info` shows no `voter_change` any more, or the next command is refused.

A drained node still holds old records, and others may need them. You have two ways:

- **Wait.** Leave it running until its records have expired, and then run `autobus node remove 3`. The refusal says how long that takes.
- **Go ahead.** `autobus node remove 3 --force` takes it out now. It is refused if a record would be left with no copy at all. The records that were on this node have one copy less from then on, since **old records are not copied to other nodes**. New ones have all their copies.

A node that was removed stops by itself. To use the machine again, delete its data directory and join as a new node.

### Change a setting

```sh
autobus config get
autobus config set --retention 7d
autobus config set --retention 24h --force     # shorter: older records are deleted
```

A node's address, zone or share of the work: `autobus node update 2 --advertise wss://new.example.com`, `--zone`, `--weight`. The address is tried out before it is accepted.

Leave the timers as they are unless you know that your network needs others. If nodes are far apart or their proxy takes long to reload, raise `--store-timeout` and `--node-timeout` together. The first has to be the smaller one.

### Backups

**Never copy a data directory in order to start it somewhere else, and never restore one from a snapshot or a backup.** A node that wakes up with an old memory of itself can break the promises that it made to others. If a node is lost, add a new one. The other copies are the backup, and for anything beyond that, read the queues and store the records elsewhere.

Moving a disk to another machine is fine, if the old machine will certainly not start the node again.

## Watch a cluster

### Addresses

| Address | Answer |
|---|---|
| `https://n1.example.com/_autobus/health` | 200 if the node runs and other nodes can use it |
| `https://n1.example.com/_autobus/ready` | 200 if it takes clients, otherwise 503. Use this one for a load balancer |
| `http://127.0.0.1:9100/metrics` | numbers for Prometheus, only on the machine itself and only with `--metrics-listen` |

### Alerts

These are worth waking somebody for, or at least a look on the next day. Every number has a description in `/metrics`.

```yaml
groups:
  - name: autobus
    rules:
      - alert: AutobusNodeAway
        expr: up{job="autobus"} == 0 or autobus_node_ready == 0
        for: 2m
      - alert: AutobusNodesDown
        expr: max(autobus_registry_nodes_down) > 0
        for: 2m
      - alert: AutobusVoterMissing
        expr: min(autobus_registry_voters_heard) < max(autobus_registry_voters)
        for: 2m
      - alert: AutobusStalled
        expr: max(autobus_registry_recoveries_stalled) > 0
        for: 5m
      - alert: AutobusDiskFull
        expr: autobus_store_full == 1
      - alert: AutobusDiskFillsUp
        expr: predict_linear(autobus_store_free_bytes[6h], 24 * 3600) < 0
        for: 1h
      - alert: AutobusDiskSlow
        expr: autobus_store_unsynced_seconds > 10
        for: 1m
      - alert: AutobusDamage
        expr: increase(autobus_store_damaged_blocks_total[1h]) > 0
      - alert: AutobusRecordsLacking
        expr: autobus_node_lacking_epochs > 0
        for: 1h
      - alert: AutobusNodesDisagree
        expr: increase(autobus_registry_digests_differ_total[1h]) > 0
```

Watch the certificates of the proxies as well. An expired one goes unnoticed at first, since connections that stand go on working. Then new ones fail, and the node counts as down.

### What a node says

A node writes to stderr, so with systemd it is in `journalctl -u autobus`. These lines matter most.

| Line | Meaning |
|---|---|
| `ready: clients are admitted` | all is well |
| `not ready: clients are turned away` | the node has lost contact with most voters |
| `node 3 counts as down: ...` | with the nodes that say so, and why |
| `new connections to node 3 fail: ...` | often a certificate or the proxy |
| `the disk with the records is full ...` | see [below](#a-disk-is-full) |
| `run failed: ...` | the node has ended, and this is why |

Lines such as `no data link to node 3` while nodes start are normal, if `linked with node 3 again` follows.

## When something goes wrong

Begin with `autobus node list` and `autobus shard list --stalled`. If one node does not answer, name several: `AUTOBUS_SERVER=wss://n1.example.com,wss://n2.example.com`.

### Publishing is refused

`autobus pub` names the reason.

| Reason | Meaning | What to do |
|---|---|---|
| `shard_unavailable` | too few storage nodes are up for all the copies, or a move is under way | if it lasts, bring a node back or [add one](#add-a-node) |
| `recovery_in_progress` | another node is taking over | wait a few seconds. If it lasts, see [a shard cannot go on](#a-shard-cannot-go-on) |
| `id_not_ready` | message IDs cannot be checked yet, for instance for one deduplication window after records were lost | wait. Records without an ID are accepted |
| `capacity_exhausted` | [a disk is full](#a-disk-is-full), and there is no other node to go to | make room |
| `write_cap_reached` | a shard waits for a node that is away, and has taken all that it may meanwhile | bring the node back |
| `ingress_not_ready` | this node takes no clients right now | use another one |
| `permission_denied` | the key may not publish | see [keys](#keys-and-permissions) |

### A node is down

With a spare node the cluster has already moved on. Look at why it ended (`journalctl -u autobus`), and start it again. It catches up by itself.

**If it said that its disk failed, or did not answer for a minute, look at the disk first.** What a node cannot read or write any more is not worth starting.

### A node is gone for good

Here node 3 is lost with its disk, and node 4 takes its place as a voter.

```sh
autobus node demote 3             # if it voted. Wait until `autobus info` shows no voter_change
autobus node promote 4            # wait again
autobus node block 3              # keeps it out for good, even if it turns up again
autobus node remove 3 --force
```

Then [add a new node](#add-a-node) soon, so that there is a spare again. If `node remove` says that this node had the only copy of something, see [records are lost for good](#records-are-lost-for-good).

### A disk is full

A node with a full disk stores nothing new and says so in `autobus node list` (`FULL`). It still takes clients, answers reads and runs admin commands, and its shards move to other nodes if there are enough. If there are not, publishing is refused with `capacity_exhausted`. Nothing that has not expired is deleted.

Make room in one of these ways:

- Keep records for a shorter time: `autobus config set --retention 48h --force`. Older records are deleted for good. The space comes back file by file, and a file goes once all in it has expired.
- Make the file system larger.
- Add nodes, and then run `autobus shard rebalance`. That helps new records. What is stored stays where it is until it expires.

The node takes records again by itself once there is room. **Never delete files in a data directory.**

### A certificate has expired, or the proxy does not work

The node runs, but `autobus node list` shows it as down, with `fresh_dial` under `SUSPECTS`. Other nodes say `new connections to node 3 fail` and why. Repair the proxy. The node counts as up again a few seconds later.

### Damaged records

Nodes read their files through once a week and repair what they can: a node copies a damaged record from another one that has it. The log and `autobus_store_damaged_blocks_total` say so. There is nothing to do if `lacking_epochs` in `autobus node info` goes back to 0. A disk that does it again should be replaced.

To check a node that does not run, reading everything and changing nothing:

```sh
sudo -u autobus autobus local inspect --data /var/lib/autobus/data --verify-crc
```

### A shard cannot go on

`autobus shard list --stalled` shows which ones, and under `BLOCKED` what they wait for. `autobus shard info 17` has the details.

- `id_hold` goes away by itself after one deduplication window. Until then the shard takes only records without a message ID.
- Something with `node-3` in it, such as `fence:node-3`, means that the shard needs node 3. **Bring that node back, and the shard goes on by itself.**
- `unassigned` means that too few storage nodes are up for all the copies.

Until the shard goes on, a read ends in front of the place in question, without an error, as if nothing had come after it.

What follows is only for nodes that will never come back, since it gives records up.

### Records are lost for good

If all nodes that hold a record are destroyed, the cluster waits for them. It does not decide by itself that the record is lost: you have to say so. **This cannot be undone,** not even if the disk is found again. Readers get a `loss` gap at these places.

With three copies it takes the loss of all three nodes that have the record. They need not go at the same time, since old records are not copied to other nodes: whoever loses a node for good has two copies of what it held until those records expire. With one copy it happens whenever a node is destroyed.

The commands name a node together with its last start, as `generation:node:start`. The generation is `active_generation` in `autobus info`, and the start is `BOOT` in `autobus node list`. In the examples that is `7504ecd60cb307b62da376925f233eb7:3:8`.

First let the cluster list what only this node had:

```sh
autobus shard force-end --destroyed-node 7504ecd60cb307b62da376925f233eb7:3:8 \
  --dry-run --plan-out plan.json
```

Nothing has changed so far. Read the list, and if you agree:

```sh
autobus shard force-end --plan plan.json --accept-loss --reason "node 3 burned down"
```

The list leaves out shards with the reason `no_fence`. There, every node that stored the newest records is gone, and nobody can say any more what was written last. Each of these shards needs a command of its own, which gives up all that was written to it since it last moved. Take the numbers from `autobus shard info 17`: the epoch with `phase=closing`, its `seq`, and every node under its `replicas`.

```sh
autobus shard abandon-epoch 17 --generation 7504ecd60cb307b62da376925f233eb7 --epoch 2 \
  --sequencer 7504ecd60cb307b62da376925f233eb7:3:8 \
  --confirm-destroyed-incarnations 7504ecd60cb307b62da376925f233eb7:3:8 \
  --waive-linearizability --accept-loss --reason "node 3 burned down"
```

**Be certain that these nodes are off for good.** One that still runs somewhere, cut off from the others, could go on answering publishers whose records nobody will ever see. [Loss](design.md#loss-forced-recovery-and-break-glass-abandonment) in the design has the reasons.

### All admin keys are lost

On a machine whose node is a voter:

```sh
autobus key gen --out new-admin.nk                      # on your machine. Prints the public key
sudo systemctl stop autobus                             # on the server, and the next two
sudo -u autobus autobus local add-admin-key --data /var/lib/autobus/data --pubkey UCT7...H7TE7
sudo systemctl start autobus
```

The new key counts as soon as the node says `the admin key ... that was left with this node is on record`, a moment after its start. It can do nothing but `admin`: use `autobus key add` to let it read or publish as well. Then revoke the lost keys.

### The registry of a node is damaged

If a node says that its registry cannot be read, its records can still be fine. For a node that does not vote (demote it first if it does):

```sh
sudo systemctl stop autobus
sudo -u autobus autobus local rebind-registry --data /var/lib/autobus/data --seed wss://n1.example.com
sudo systemctl start autobus
```

It keeps its number, its key and its records, and gets the registry from another node. After a crash, wait until it counts as down.

### Most voters are gone for good

If more than half of the voters are down, all clients are turned away. **If you can bring back enough of them, do that, and nothing else is needed.** What follows is only for voters that are destroyed. It rebuilds the cluster from what is left, and it can lose records.

1. **Make sure that the lost nodes can never start again,** and stop every other node of the cluster. An old node that comes back later would form a second cluster.
2. On every node that is left, look at how far it is: `autobus local inspect --data /var/lib/autobus/data --verify-crc`. Take the one with the highest `registry_applied`, and export from it:
   ```sh
   sudo -u autobus autobus local snapshot-export --data /var/lib/autobus/data --out /var/lib/autobus/registry.snapshot
   ```
3. On the same node, prepare the new start **once**. Here nodes 1 and 2 are destroyed, and nodes 3, 4 and 5 are to vote:
   ```sh
   sudo -u autobus autobus local recover-cluster prepare --data /var/lib/autobus/data \
     --snapshot /var/lib/autobus/registry.snapshot --out /var/lib/autobus/recovery.bundle \
     --voters 3,4,5 --confirm-destroyed-voters 1,2
   ```
   It lists the shards that lose something, and those that may.
4. Copy `recovery.bundle` to every node that is left, and install the same file on each:
   ```sh
   sudo -u autobus autobus local recover-cluster install --data /var/lib/autobus/data --bundle /var/lib/autobus/recovery.bundle
   ```
5. Start all of them. For now only admins get in.
6. The registry may have gone back a little. Look at `autobus key list` and `autobus node list`: a key that you revoked or a node that you blocked shortly before may count again. Put that right.
7. Let the clients in: `autobus cluster admit-clients` shows what there is to check, and with `--yes` it does it.

Every queue gets a `loss` gap with the reason `cluster_recovery`, even if nothing was lost. Join tokens are gone. Keep the bundle: a node that was off during all this needs it before it can take part again.

### A node refuses to start

The last line says why. The most common ones:

| It says | What to do |
|---|---|
| that another process answers with its key, or has run under its identity | the same node runs somewhere else, or this directory is a copy. Find the other one. If this is the copy, delete it and join as a new node |
| that an operator removed it | delete its data directory and join as a new node |
| that a newer version is needed | install the version that the others have |
| something about the file system | see [machines](#machines). `--allow-unsafe-fs` is for tests only |

## Limits

| What | Limit |
|---|---|
| size of a record | 1 MiB |
| shards | 65,536, fixed at `init` |
| copies | 1 or 3 |
| client connections to a node | 1,024 |
| requests under way on one connection | 256, or 16 MiB |
| message IDs remembered for a shard | 1,048,576. With the window of 2 minutes that is about 8,700 records with an ID in a second |
| length of a join token's life | 365 days |

**Speed.** One queue is never faster than one node. Three nodes together on one machine with 8 cores and one SSD, which also ran the publishers, took 16,000 records of 100 bytes in a second, or 9,500 of 8 KB, with three copies of each. At half of that, the middle answer took 3 to 4 ms. Clusters on machines of their own, and spinning disks, have not been measured yet: try it with your own load.

**Not there:** consumers that the server keeps track of, sharing a queue out among workers, wildcards over queues, permissions for single queues, a retention for single queues, and copying old records to a new node. The design lists [what is deferred](design.md#deferred).
