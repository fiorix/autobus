# Autobus user guide

How to set up a cluster, use it, look after it, and what to do when something goes wrong. The [README](../README.md) says what Autobus is, and the [design](design.md) says how it works and why.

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
- **Voters**: the nodes that decide about the cluster itself: which nodes there are, keys, settings, and which node stores what. All this is the **registry**, and every node has a copy of it. More than half of the voters have to be up, or the cluster turns all clients away.

| Nodes | Copies | Voters | When one node is down | When two are down |
|---|---|---|---|---|
| 1 | 1 | 1 | nothing works until it is back | - |
| 3 | 3 | 3 | **reading goes on, publishing stops** until the node is back | nothing works |
| 4 | 3 | 3 | all goes on after a short pause | nothing works if both were voters, otherwise reading goes on |
| 5 | 3 | 5 | all goes on after a short pause | all goes on after a short pause |

**Take four nodes or more if publishing has to go on while one is down.** Three nodes keep three copies, but have no other node to take over for the one that is missing. That counts for restarts and updates too.

The pause is about five seconds after a crash, which is how long a node may be silent (`node-timeout`), and about a second when a node is stopped in order. Publishers that use [message IDs](#publish) and try again get through. Without an ID, a publisher may be told that nobody knows whether its record was stored.

With three nodes, the very last records from before a crash can be read only once the node is back. They are not lost.

An even number of voters is no safer than one voter less. Use 1, 3 or 5. Nodes that do not vote follow along and do everything else.

### What an acknowledgement means

A publisher gets its answer once every copy is **in the memory** of its node. The disks follow, usually within a second or two. A disk that does not keep up takes longer. So a record that was acknowledged is lost only if all nodes with a copy crash before one of them has written it: if the power of all of them fails at once, the last second or two are lost. With one copy, one crash is enough. Put the copies where they do not fail together: give each node a `--zone`, such as its rack or site, and the copies go to different zones as long as there are enough.

If records are lost, nobody passes over it in silence: readers get a gap of the kind `loss` at that place.

### Machines

- **Linux**, on ext4, XFS or btrfs for cluster nodes. A node refuses `tmpfs`, `overlayfs`, NFS, FUSE, and ext4 mounted with `data=writeback`. It does not refuse others, such as CIFS, CephFS or ZFS, but nobody has tried them. Do not use a file system that comes over the network. Autobus has been tested on ext4. Try XFS, btrfs and spinning disks with your own load first.
- **Clients and operator machines:** the `autobus` client and admin CLI (`pub`, `read`, `info`, `config`, `cluster`, `node`, `shard`, `queue`, `token`, `key`) runs on Linux (`x86_64`, `aarch64`), macOS (`aarch64`), FreeBSD (`x86_64`, `aarch64`), and Windows (`x86_64`, `aarch64`). Install the latest release with `curl -fsSL https://raw.githubusercontent.com/fiorix/autobus/main/install.sh | sh` on Linux, macOS, or FreeBSD, or `irm https://raw.githubusercontent.com/fiorix/autobus/main/install.ps1 | iex` in PowerShell on Windows. Any system can also publish and read with a NATS client library.
- **Memory:** 2 GiB for a node is a good start. The store alone can take 1.25 GiB under full load. Do not set a tight `MemoryMax=`: if the system kills a node for want of memory, that is a crash.
- **Disk:** what is published in a second, times the retention, times the copies, divided by the number of nodes. An example: 1 MiB/s, kept for 72 hours, with three copies on four nodes, is about 190 GiB for each node. Plan for one node less, since the others take over what it would store: 253 GiB. If most of it goes into one queue, do not divide at all, since three nodes hold all of that queue.
  - Records stay somewhat longer than the retention, and go in whole files. Count a tenth and one hour more: 282 GiB.
  - Count small records with 30 bytes more than they have, and with their message ID and headers.
  - A node stops storing when no more than 5 percent and another 576 MiB of its disk are free, and never later than at 1.75 GiB. On ext4 another 5 percent are kept for root, unless you made the file system with `-m 0`. So the example needs a disk of 320 GiB.
- **A file system of its own** for `/var/lib/autobus`. A node keeps some room free on its disk, but if something else fills it, the node cannot write, ends, and does not start again until there is room. The same goes for virtual disks that promise more space than there is.
- **A second disk for metadata** is possible: `--meta-dir` at `init` or `join` puts what is synced most on another disk, such as an SSD beside spinning ones. It cannot be added or moved later. The two directories belong together: if one is lost, the node is lost. **Do not start a copy of the data directory alone:** its file `meta.ref` leads to the metadata of the original, and the copy would run as the original node. A node also stops storing when that disk has no more than 1 GiB free.
- **Network:** every node has to reach every other one at its URL. There is no way through NAT.
- **Clock:** keep the clocks right, for instance with NTP. The timestamps of records come from them. How long records are kept does not depend on them.

### What is fixed for good

Two choices are made with `autobus init` and stay for the life of the cluster.

- `--shards` (256 unless given): every queue belongs to one shard, and a shard is written by one node at a time. Whenever a shard gets another writer or other nodes to store it, it begins a new **epoch** on these nodes. The older epochs stay on the nodes that stored them until they expire. 256 is right for most clusters. With many thousands, nodes have work to do even when nobody publishes, and a start of the whole cluster takes longer.
- `--max-dedup-window` (2 minutes unless given): the longest time over which a repeated message ID can ever be recognised. If you may want more than two minutes one day, say so now. It has to be shorter than the retention, which is 72 hours unless changed.

The number of copies can be changed later, with `--force`, and that counts for new records only.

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

A queue needs no setup. It is there with its first record, and gone when its last one has expired. A name has 1 to 255 printable ASCII characters without spaces, `*` or `>`, with non-empty parts separated by dots, such as `orders.eu`. It cannot be `_INBOX` or begin with `$` or `_INBOX.`.

To begin anew, stop the node with Ctrl-C and delete `./n1` and `./admin.nk`.

## Set up a cluster

This sets up four nodes, `n1.example.com` to `n4.example.com`, with three copies and three voters.

### 1. On every machine: a user, a directory and the program

Install the latest Linux release directly into `/usr/local/bin` with `install.sh` (or download a release archive manually and run `sudo install -m 755 autobus /usr/local/bin/autobus`):

```sh
curl -fsSL https://raw.githubusercontent.com/fiorix/autobus/main/install.sh | sudo AUTOBUS_INSTALL_DIR=/usr/local/bin sh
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

To reach a cluster over WireGuard without a system tunnel interface, give the client CLI a `wg-quick` file (`0600`) with `--wireguard` or `AUTOBUS_WIREGUARD`. Outgoing connections dial through the in-process tunnel and fail closed outside `AllowedIPs`.

Without a proxy, nodes can use `ws://` addresses and listen on the network themselves with `--listen`. Nothing is encrypted then, so do that only in a network that you trust.

### 3. On every machine: a service

`/etc/systemd/system/autobus.service`:

```ini
[Unit]
Description=Autobus node
After=network-online.target
Wants=network-online.target
RequiresMountsFor=/var/lib/autobus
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

- A start reads all records once to check them, which takes 7 minutes for 190 GiB at 500 MB/s, and the node does not answer until then. Do not set a time limit for the start.
- A node that finds its disk broken ends with an error. The limit of three starts keeps it from trying for ever. With a large store make `StartLimitIntervalSec` longer than three starts take. Your own restarts count too: after the third, `sudo systemctl reset-failed autobus` lets you go on.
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

With a private CA, add `--ca /etc/autobus/ca.pem` to `autobus join`, since `sudo` does not pass `AUTOBUS_CA` on. The user `autobus` has to be able to read the file.

### 6. Make three of them voters

```sh
autobus node list
autobus node promote 2 3
autobus info
```

`voter_nodes` has to say `1,2,3` in the end. Go from one voter to three in one step as here, since two voters are worse than one: if either is down, nothing works. From three on, change one at a time: for five voters, promote node 4, wait until `voter_nodes` in `autobus info` names it and `voter_change` is gone, and then promote node 5. `node promote` takes exactly two nodes if there is one voter, and exactly one node otherwise. Anything else is refused, and so is a node that votes already.

### 7. Check

Name more than one node from now on, so that your commands get through when one is down:

```sh
export AUTOBUS_SERVER=wss://n1.example.com,wss://n2.example.com,wss://n3.example.com,wss://n4.example.com
autobus node list                         # every node: active, UP yes
autobus pub test hello && autobus read test --wait 2s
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
- Another node can hear of the change a moment later. Until then it refuses a new key and still takes a revoked one. `autobus --server <node> info` brings that node up to date before it answers.
- `admin` alone allows neither publishing nor reading, and is not enough for most admin commands, since they look at the cluster first. An operator's key needs `admin,read`.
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

`autobus pub` tries again by itself for 30 seconds (`--retry-timeout`), and then names the last answer that it got. If nobody knows whether the record was stored, it tries again only if the record has an ID, and only within the deduplication window. Without an ID it ends at once with exit code 5.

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

After a node has failed, records can be held back for some seconds, and longer if too few nodes are left. `autobus read` then prints what there is, says on stderr that there can be more, and exits with 3. Read on later, with the same `--cursor-file` or with `--after` and the cursor that it names. It cannot know whether the records that are held back are of this queue or of another one in the same shard. With `--follow` it waits for them by itself.

Reading takes nothing away. Any number of readers can read the same queue, each at its own pace, until the records expire. The cluster does not know who has read what, and does not share the records of a queue out among several workers.

### Gaps

A reader who comes to a place where records are missing is told so.

| Gap | Meaning | What to do |
|---|---|---|
| `trimmed` | the records expired before you read them | read more often, or raise the retention |
| `loss` | acknowledged records may be lost, for instance since all copies crashed at once | find out from the publishers what is missing |
| `loss` with the reason `cluster_recovery` | the cluster was rebuilt after most voters were lost | the same |

A `loss` gap says that records may have been lost somewhere in the shard. It can show up in a queue that has lost nothing.

`autobus read` reports a gap and goes on. As a rule that is a line on stderr. With `--format jsonl` or `--json` it is an object with `"type":"gap"` on stdout, among the records, and with `--format pretty` a line `[GAP ...]` there.

With `--fail-on-gap` it stops in front of a gap and exits with 6. To go past that gap and still stop at a later one, run it again with `--fail-on-gap --skip-gap`, from the place where it stopped: with the same `--cursor-file`, or with `--after` and the last record before the gap.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | done |
| 1 | an error that trying again does not cure |
| 2 | something is wrong with the command line |
| 3 | not possible right now, try again later. `autobus read` also ends with it if there can be more than it could print |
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
  servers: process.env.AUTOBUS_SERVER.split(","),
  authenticator: nkeyAuthenticator(seed),
});

try {
  const h = headers();
  h.set("Nats-Msg-Id", "order-101");
  const reply = await nc.request("orders", JSON.stringify({ id: 101 }), { headers: h, timeout: 10_000 });
  const answer = reply.json();
  if (answer.error) {
    const again = answer.error.retryable || answer.error.code === 504;
    throw new Error(`${answer.error.reason}, worth trying again with the same ID: ${again}`);
  }
  console.log(answer.cursor);
} finally {
  await nc.close();
}
```

- **When to send again:** after a timeout, a lost connection, or an answer with the code 503 or 504, and always **with the same message ID**. Unless every answer was a 503, stop before the deduplication window has passed since the first try. A later one can store the record a second time.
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
- Send the record again, with the same message ID and for as long as described for JavaScript, on `nats.ErrDisconnected`, `nats.ErrTimeout`, `nats.ErrNoResponders`, `jetstream.ErrNoStreamResponse`, `context.DeadlineExceeded`, and a `*jetstream.APIError` with the code 503 or 504.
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
        const count = m.headers.get("Autobus-Batch-Count");
        const next = m.headers.get("Autobus-Next-After");
        if (!count || !next || Number(count) !== items.length) break;
        return { items, next };
      }
      const cursor = m.headers?.get("Autobus-Cursor");
      const gap = m.headers?.get("Autobus-Gap");
      if (!cursor && !gap) throw new Error(m.string());
      const reason = m.headers.get("Autobus-Gap-Reason");
      items.push(gap ? { gap, reason } : { cursor, data: m.data });
    }
  } finally {
    clearTimeout(timer);
    sub.unsubscribe();
  }
  throw new Error("the batch was not complete: ask again from the same place");
}
```

Look at each item for a `gap` before you use its `data`: `loss` and `trimmed` mean that records are missing there. Save `next` once you have dealt with the batch, and pass it as `after` for the next one. An empty batch is normal: it means that nothing new came within `wait_ms`. [Read](design.md#read) in the design has every field.

A record can be missing for a moment from a read that comes right after it was published, if another node answers. It is there a moment later, in its place.

## Look after a cluster

The commands that change something need a key with `admin` and `read`, those that only show something need `read`. `autobus key list` and `autobus token list` need `admin`. Most of those that change something take `--dry-run`, which checks everything and changes nothing.

If a command answers `refused as unsafe`, it says what would go wrong. `--force` passes over most of these reasons. Read them first: they are nearly always right.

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
2. Wait until `https://n2.example.com/_autobus/ready` answers 200 and `autobus node info 2` shows `compared: yes` and `lacking_epochs: 0`: the node has compared its disk with the registry, and has no records left to copy from others.
3. Go on with the next node. Do the voters last.

Once every node runs the new version, `autobus cluster upgrade-finalize` switches on what is new in it. Until then you can go back to the old program, and afterwards you cannot. If there is nothing to switch on, it says so. A node that is gone for good holds this up until you block or remove it.

### Add a node

As in [step 5](#5-let-the-others-join). A new node gets work bit by bit, as long as all others are up. To give it its share at once:

```sh
autobus shard rebalance
```

### Take a node out

In good order, for node 3. **With three nodes, [add the new node](#add-a-node) first.** It gets a number of its own, which then goes in place of 4.

```sh
autobus node promote 4        # only if node 3 votes: another one takes its place. Wait, see below
autobus node demote 3         # only if it votes. Wait again
autobus node drain 3          # gives its work to others
autobus node list             # wait until TO_LEAVE of node 3 is 0
```

After each change of the voters, wait until `autobus info` shows no `voter_change` any more, or the next command is refused.

As long as a node is being drained, no node can `join` or run `rebind-registry` with it as the `--seed`. Name another node there. If there is none, run `autobus node undrain 3`, let the node in, and drain node 3 again.

A drained node still holds old records, and others may need them. You have two ways:

- **Wait.** Leave it running until its records have expired, and then run `autobus node remove 3`. The refusal says how long that takes.
- **Go ahead.** `autobus node remove 3 --force` takes it out now. It is refused if no other node **that is up** has a copy of some record. The records that were on this node have one copy less from then on, since **old records are not copied to other nodes**. New ones have all their copies.

If `node remove` says that the node is still assigned, try again in a moment. A node that was removed stops by itself. To use the machine again, delete its data directory, and that of `--meta-dir` if it has one, and join as a new node.

### Change a setting

```sh
autobus config get
autobus config set --retention 7d
autobus config set --retention 24h --force     # shorter: older records are deleted
```

A node's address, zone or share of the work: `autobus node update 2 --advertise wss://new.example.com`, `--zone`, `--weight`. The address is tried out before it is accepted.

Leave the timers as they are unless you know that your network needs others. If nodes are far apart or their proxy takes long to reload, raise `--store-timeout` and `--node-timeout` together. The first has to be the smaller one.

### Backups

**Never copy a data directory in order to start it somewhere else, and never restore one from a snapshot or a backup,** nor a virtual machine that has one. A node that wakes up with an old memory of itself can break the promises that it made to others. If a node is lost, add a new one. The other copies are the backup, and for anything beyond that, read the queues and store the records elsewhere. With one copy (`--replication 1`) there is no backup at all: a lost disk is lost records.

### Move a node

A node can move to another machine with its disk, if the old machine will certainly not start it again. Let the name of the node lead to the new machine first, set up the proxy there, and give the files to the user `autobus` of that machine (`chown -R`). A directory given with `--meta-dir` has to be at the same path again.

To put a node on a larger disk, stop it, mount the new disk in another place, copy all of `/var/lib/autobus` to it with `cp -a`, and run `sync`. **Rename the old directory, or unmount the old disk,** before you mount the new one at `/var/lib/autobus`. Otherwise the old copy lies hidden below, and the node starts from it if the new disk is missing one day. Never start the old copy again, and delete it as soon as the node is ready. In a cluster with one voter nothing would warn you.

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
        expr: up{job="autobus"} == 0 or autobus_node_answers == 0 or autobus_node_ready == 0
        for: 2m
      - alert: AutobusNodesDown
        expr: max(autobus_registry_nodes_down) > 0
        for: 2m
      - alert: AutobusVoterMissing
        expr: autobus_registry_voters_heard < autobus_registry_voters and autobus_registry_votes == 1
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
        expr: >
          increase(autobus_store_damaged_blocks_total[1h]) > 0 or
          (autobus_store_damaged_blocks_total > 0 unless autobus_store_damaged_blocks_total offset 1h)
      - alert: AutobusRecordsLacking
        expr: autobus_node_lacking_epochs > 0
        for: 1h
      - alert: AutobusNodesDisagree
        expr: increase(autobus_registry_digests_differ_total[1h]) > 0
      - alert: AutobusOtherHistory
        expr: autobus_node_alerts_total{kind="other_history"} > 0
```

Watch the certificates of the proxies as well. An expired one goes unnoticed at first, since connections that stand go on working. Then new ones fail, and the node counts as down.

### What a node says

A node writes to stderr, so with systemd it is in `journalctl -u autobus`. These lines matter most.

| Line | Meaning |
|---|---|
| `ready: clients are admitted` | all is well |
| `not ready: clients are turned away` | the node has lost contact with most voters, was blocked, or is stopping |
| `node 3 counts as down: ...` | with the nodes that say so, and why |
| `new connections to node 3 fail: ...` | often a certificate or the proxy |
| `records of ... are damaged or gone on this node ...` | see [below](#damaged-records) |
| `the disk with the records is full ...` | see [below](#a-disk-is-full) |
| `storage write failed: ...` or `storage writer stopped: ...` | the disk refused a write, and the node ends, unless it was only copying a record to repair it. See [below](#a-node-is-down) |
| `ALERT: this node has another history of the cluster than node 3 ...` | one of the two was set back to an old copy, and this node cannot catch up from the other. See [two histories](#two-histories) |
| `... the two have different histories` | the same, noticed when the two nodes connect. See [two histories](#two-histories) |
| `... the refused node has a later start on record, in slot 114 ...` | if `BOOT` in `autobus node list` is a smaller number for it than the one in this line, the two have [different histories](#two-histories). If not, an old process of it still runs somewhere |
| `run failed: the disk with ... answered nothing for a minute ...` | the disk hangs. Look at it before you start the node again |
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
| `capacity_exhausted` | too much at once, or [a disk is full](#a-disk-is-full) and there is no other node to go to | look at `FULL` in `autobus node list`. If no node says `yes` there, publish more slowly or over more queues, and see the [limit for message IDs](#limits) |
| `write_cap_reached` | a shard waits for a node that is away, and has taken all that it may meanwhile | bring the node back. If it is gone for good, see [a shard cannot go on](#a-shard-cannot-go-on) |
| `unknown_outcome` | the record was sent on, and no answer came back. It may be stored | send it again with the same message ID within the deduplication window, or look for it in the queue |
| `ingress_not_ready` | this node takes no clients right now | use another one |
| `permission_denied` | the key may not publish | see [keys](#keys-and-permissions) |

### A node is down

With a spare node the cluster has already moved on. Look at why it ended (`journalctl -u autobus`), and start it again. It catches up by itself.

**If the log says `storage write failed` or `storage writer stopped`, or that the disk answered nothing for a minute, look at the disk first.** Do not start a node on a disk that fails. If it says `No space left on device`, see [a disk is full](#a-disk-is-full).

### A node is gone for good

Here node 3 is lost with its disk, and node 4 takes its place as a voter. **With three nodes, [add the new node](#add-a-node) first.** Publishing goes on as soon as it is up. Then go on here with the number that it got in place of 4.

```sh
autobus node demote 3             # if it voted. Wait until `autobus info` shows no voter_change
autobus node promote 4            # wait again
autobus node block 3              # keeps it out if it turns up again, until you unblock or remove it
autobus node remove 3 --force
```

`block` can be taken back with `autobus node unblock 3`, `remove` cannot. If there is a chance that the disk can be saved, wait with `remove`.

If `node remove` says that the node is still assigned, wait a moment. If it stays so, see [a shard cannot go on](#a-shard-cannot-go-on). If it says that this node had the only copy of something, see [records are lost for good](#records-are-lost-for-good). With one copy `node block` says that as well, and needs `--force`.

Then [add a new node](#add-a-node) soon, unless you have already, so that there is a spare again.

### A disk is full

`autobus node list` says `FULL` for a node whose disk is full. If it says so for none, this is not your problem.

Such a node stores nothing new. It still takes clients, answers reads and runs admin commands, and its shards move to other nodes if there are enough. If there are not, publishing is refused with `capacity_exhausted`. Nothing that has not expired is deleted.

Look at `autobus shard list --stalled` first. A shard that cannot go on keeps files from being deleted, also what has expired in them. Otherwise make room in one of these ways:

- Make the file system larger. The node may go on running.
- Add nodes, and then run `autobus shard rebalance`. That helps new records. What is stored stays where it is until it expires.
- Keep records for a shorter time: `autobus config set --retention 48h --force`. **Older records are deleted for good.** The first space comes back within seconds, if a whole file has expired, and the rest file by file.

The node takes records again by itself once there is room. **Never delete files in a data directory.**

If the log says `storage write failed` or `storage writer stopped` with `No space left on device`, something else has taken the room that the node leaves free, and the node has ended. Remove that, not files of the node, and start it again: `sudo systemctl reset-failed autobus && sudo systemctl start autobus`.

### A certificate has expired, or the proxy does not work

The node runs, but `autobus node list` shows it as down, with `fresh_dial` under `SUSPECTS`. Other nodes say `new connections to node 3 fail` and why. Repair the proxy. The node counts as up again a few seconds later.

### Damaged records

Nodes read all their files when they start, each file again a day after it was written, and then once a week. What is damaged they copy from another node that has it. The log says `records of epoch 2 of shard 17 are damaged or gone on this node`, and `this node lacks no records any more` once all is copied or has expired. At most one of these lines comes a minute, and damage that was repaired in the meantime is told with the next one. There is nothing to do then, and `lacking_epochs` in `autobus node info` is 0 again. `autobus_store_damaged_blocks_total` counts what was found. A disk that does it again should be replaced.

If it does not go back within an hour, restart the node: what a shard is still writing to is repaired only after that. There is no hurry as long as the other nodes have the record, and with three nodes nobody can publish while it starts, so choose the time. If it is still not 0 then, the nodes that have the record are down, or none has it any more, which with one copy is always so. `autobus shard info` shows it under `lacking`. Reads of the queue stop in front of it, with exit code 3, until it has expired.

To get past it before that, give up just this record, with the command in step 3 of [records are lost for good](#records-are-lost-for-good). Take the epoch and the range that all its nodes lack from `lacking`. Nothing else in that section is meant for this case: **do not turn off or remove a node for it, and do not make the list in step 1.** That list gives up all that only this node has, and with one copy that is everything on it. First start all nodes that `autobus shard info` names for that epoch. The command refuses if one that is up still has the record, but it cannot ask one that is down. If it wants a `confirm-stop` for a node that still runs with that start, restart this node first.

To check a node that does not run, reading everything and changing nothing:

```sh
sudo -u autobus autobus local inspect --data /var/lib/autobus/data --verify-crc
```

If records are damaged or gone, the command says so and ends with 1. They are behind `damaged=` and in lines that begin with `missing_copies`. `unknown_files` and `missing_files` name the files that they were in, also after everything has been copied again. Numbers behind `damaged=` can also be damage that was repaired since: then a line `found_copy` names the same epoch, with these numbers in its range. Whether the files are the newest ones the command cannot tell: if a disk was set back to an older state, only the running node notices what is missing.

### A read stops

- `autobus read` says `read unavailable: no node gave ... of shard 17` and exits with 3: all nodes that have this record are down, or it is damaged on all of them. It can be a record of another queue of the shard. `autobus shard list --stalled` does not show that. Bring one of the nodes back: `autobus shard info 17` lists them under `copies`. If the record is damaged, see [damaged records](#damaged-records). If the nodes are destroyed, see step 3 of [records are lost for good](#records-are-lost-for-good). A node that was removed is still in the list, and is gone as well.
- `autobus read` says that there can be more and exits with 3, or a client of your own gets no more records although more have been published: the shard waits for something, see the next section.

A queue always belongs to the same shard. `autobus queue info orders` tells which one.

### A shard cannot go on

`autobus shard list --stalled` shows which ones, and under `BLOCKED` what they wait for. `autobus shard info 17` has the details.

- `id_hold` goes away by itself after one deduplication window. Until then the shard takes only records without a message ID.
- `unassigned` means that there are not enough nodes to store all the copies. Nodes that are full, draining or blocked do not count.
- `epoch-2:fence:node-1` and the like: none of the nodes that stored this part of the shard, its epoch 2, has answered. **Bring them back.** With three copies, two of them are enough if they were stopped in order. After a crash it takes all three. A node that was only cut off and ran on is enough by itself. Once one has answered, `decision` takes the place of `fence`.
- `epoch-2:decision`: some have answered, but it is not certain yet what was written last. `autobus shard info 17` shows `tail: none` for the ones that are missing. **Bring them back.**
- `epoch-2:sequencer_stop`: records were lost, and the cluster has to know that the node after `seq=` in `autobus shard info 17` stopped. Bring it back, or see [records are lost for good](#records-are-lost-for-good).
- `epoch-2:repair:1:350`: records are being copied. If it lasts, there are not enough nodes to copy to, or a node with these records is away. `autobus shard info 17` names the nodes under `copies`.
- `write_cap`: the shard waits for one of the things above, and takes only a limited amount meanwhile.
- `store_gate_closed` stands beside `fence` or `decision` and goes away with them. `fence` without a node and `recovery` pass by themselves.

Until the shard goes on, a read ends in front of the place in question. `autobus read` then says that there can be more and exits with 3. A client of your own gets no error, only no more records: `shard list --stalled` shows whether something is held back.

What follows is only for nodes that will never come back, since it gives records up.

### Records are lost for good

If all nodes that hold a record are destroyed, the cluster waits for them. It does not decide by itself that the record is lost: you have to say so. **This cannot be undone,** not even if the disk is found again. Readers get a `loss` gap at these places.

**Be certain that these nodes are off for good.** One that still runs somewhere, cut off from the others, could go on answering publishers whose records nobody will ever see. And if one of them is only down, bring it back first: what it has is not lost then.

With three copies it takes the loss of all three nodes that have the record. They need not go at the same time, since old records are not copied to other nodes: whoever loses a node for good has two copies of what it held until those records expire. With one copy it happens whenever a node is destroyed.

The commands name a node together with its last start, as `generation:node:start`. A cluster has one generation from its beginning, and gets a new one only if it is [rebuilt after most voters were lost](#most-voters-are-gone-for-good). It is `active_generation` in `autobus info`, and the start is `BOOT` in `autobus node list`. A node that has not started since such a rebuild still has the generation from before. Under `replicas`, `autobus shard info` shows the start that a node had when that epoch began, which can be an earlier one: only `abandon-epoch` takes that. In the examples it is `7504ecd60cb307b62da376925f233eb7:3:8`.

**1. What only this node had.** Let the cluster make a list:

```sh
autobus shard force-end --destroyed-node 7504ecd60cb307b62da376925f233eb7:3:8 \
  --dry-run --plan-out plan.json
```

Nothing has changed so far. Read the list. If a note in it says `confirm-stop`, the cluster does not know yet that the process which last wrote to that shard has stopped. Make sure that it does not run any more, and tell the cluster so. The generation, the epoch and `seq` are in `autobus shard info 17`:

```sh
autobus shard confirm-stop 17 --generation 7504ecd60cb307b62da376925f233eb7 --epoch 2 \
  --sequencer 7504ecd60cb307b62da376925f233eb7:3:8 --confirm-fenced --reason "node 3 burned down"
```

The same goes for a shard that waits with `sequencer_stop`. Then, if you agree with the list:

```sh
autobus shard force-end --plan plan.json --accept-loss --reason "node 3 burned down"
```

If entries are `skipped`, something has changed since: make the list again.

**2. What the list leaves out with the reason `no_fence`.** There, none of the nodes that stored the newest records has answered yet. Look at `autobus shard info 17`: the epoch with `phase=closing` names them under `replicas`. **If one of them is only down, bring it back first: what it has is not lost then.** If the shard goes on waiting for the destroyed ones after that, now with `decision`, give those up with step 1 if it is one node, and with step 3 if there are several. Only if every one of them is destroyed, the shard needs a command of its own. It gives up all that was written to the shard in that epoch, which is from the last move before the loss up to the loss. What was written after that stays. Take the numbers from the same line: `epoch G/E` is `--generation` and `--epoch`, `seq` is the node that wrote it, for `--sequencer`, and every node under `replicas` has to be named. If several epochs are `closing`, look at each by itself.

```sh
autobus shard abandon-epoch 17 --generation 7504ecd60cb307b62da376925f233eb7 --epoch 2 \
  --sequencer 7504ecd60cb307b62da376925f233eb7:3:8 \
  --confirm-destroyed-incarnations 7504ecd60cb307b62da376925f233eb7:3:8 \
  --waive-linearizability --accept-loss --reason "node 3 burned down"
```

If the command warns and wants a `--confirm-abandon-risk`, one of the named nodes is up, has started again, or votes. Stop and look: that node may still have the records. Afterwards the shard takes no message IDs for one deduplication window.

**3. What the list leaves out since other nodes may have it,** with the reason `needs_other_holders` or `needs_other_members`. The line names the nodes and the range. If one of these nodes is only down, bring it back first. If all of them are destroyed or were removed, give the range up by itself:

```sh
autobus shard info 17      # the epoch: its phase, and `version` in the line `decision`
autobus shard force-end 17 --generation 7504ecd60cb307b62da376925f233eb7 --epoch 2 \
  --expected-state recovered --decision-version 1 --loss-range 1:350 \
  --accept-loss --reason "nodes 3, 4 and 5 burned down"
```

This changes nothing yet. It asks the nodes that are up whether they have the range, shows what would be lost, and prints what to add to the same command to do it. Give up one range at a time, and look up the version again for each. For an epoch with `phase=fenced` leave out `--decision-version` and `--loss-range`, and name every destroyed node of that epoch with `--gone`, separated by commas.

[Loss](design.md#loss-forced-recovery-and-break-glass-abandonment) in the design has the reasons for all this.

### All admin keys are lost

On a machine whose node is a voter:

```sh
autobus key gen --out new-admin.nk                      # on your machine. Prints the public key
sudo systemctl stop autobus                             # on the server, and the next two
sudo -u autobus autobus local add-admin-key --data /var/lib/autobus/data --pubkey UCT7...H7TE7
sudo systemctl start autobus
```

If the node keeps its metadata in a separate directory, `add-admin-key` refuses until you add `--meta-dir` with that directory. The refusal names it.

The new key counts as soon as the node says `the admin key ... that was left with this node is on record`, a moment after its start. It can do nothing but `admin`, and most commands need `read` as well. Let it have both, **and name `admin` again, or the key loses it**: `autobus key add UCT7...H7TE7 --perms admin,read,publish`. Then look at `autobus key list` and revoke the lost keys.

### The registry of a node is damaged

If a node says that its registry cannot be read, its records can still be fine. For a node that does not vote:

```sh
sudo systemctl stop autobus
sudo -u autobus autobus local rebind-registry --data /var/lib/autobus/data --seed wss://n1.example.com
sudo systemctl start autobus
```

It keeps its number, its key and its records, and gets the registry from another node. After a crash, wait until it counts as down. If the command is cut off, run it again.

If the node keeps its metadata in a separate directory, `rebind-registry` refuses until you add `--meta-dir` with that directory. The refusal names it.

As far as the old registry can still be read, the command compares it with that of the other node first. If the two are of [two histories](#two-histories), it refuses and changes nothing. **Name a voter of the cluster with `--seed`:** another node that has the same old history would agree with this one. A node that is being drained cannot be the seed.

The command also refuses if the old registry may be whole and it only cannot read it, for want of a permission or since it takes a newer version of autobus. If the disk has lost the files, move the directory that it names away, and run it again. Then nobody compares anything.

If the node voted, run `autobus node demote` against another node, and wait until `autobus info` shows no `voter_change` before you begin. Promote it again when it is up.

### Most voters are gone for good

If not more than half of the voters are up, all clients are turned away. **If you can bring back enough of them, do that, and nothing else is needed.** What follows is only for voters that are destroyed. It rebuilds the cluster from what is left, and it can lose records.

1. **Make sure that the lost nodes can never start again,** and stop every other node of the cluster. An old node that comes back later would form a second cluster.
2. On every node that is left, look at how far it is: `sudo -u autobus autobus local inspect --data /var/lib/autobus/data`. Take the one with the highest `registry_applied`, and export from it:
   ```sh
   sudo -u autobus autobus local snapshot-export --data /var/lib/autobus/data --out /var/lib/autobus/registry.snapshot
   ```
3. On the same node, prepare the new start **once**. Here nodes 1 and 2 are destroyed, and nodes 3, 4 and 5 are to vote:
   ```sh
   sudo -u autobus autobus local recover-cluster prepare --data /var/lib/autobus/data \
     --snapshot /var/lib/autobus/registry.snapshot --out /var/lib/autobus/recovery.bundle \
     --voters 3,4,5 --confirm-destroyed-voters 1,2
   ```
   Name every node that is destroyed, also those that did not vote. Those that you removed earlier count as destroyed by themselves. Do not name one that is only off: what only that node has would be given up, and it would be kept out for good. The command lists the shards that lose something, and those that may.

   If the node keeps its metadata in a separate directory, `prepare` and `install` refuse until you add `--meta-dir` with that directory. The refusal names it.
4. Copy `recovery.bundle` to every node that is left, and install the same file on each, also on the one where you made it. Only the user `autobus` may read it, so give it to that user on the other machines: `sudo chown autobus /var/lib/autobus/recovery.bundle`.
   ```sh
   sudo -u autobus autobus local recover-cluster install --data /var/lib/autobus/data --bundle /var/lib/autobus/recovery.bundle
   ```
5. Start all of them. For now only admins get in.
6. The registry may have gone back a little. Look at `autobus key list` and `autobus node list`: a key that you revoked or a node that you blocked shortly before may count again. Put that right.
7. Let the clients in: `autobus cluster admit-clients` shows what there is to check, and with `--yes` it does it.

Every queue gets a `loss` gap with the reason `cluster_recovery`, even if nothing was lost. Join tokens are gone. For one `--max-dedup-window` records with a message ID are refused with `id_not_ready`. If fewer nodes are left than there are copies, nobody can publish before others have joined. With fewer than three voters, add some soon. Keep the bundle: a node that was off during all this needs it before it can take part again.

### Two histories

If most voters were set back to an old copy together, for instance by restoring their machines, the cluster forgets what it decided after that copy, and decides other things instead. **Never restore voters that way.** A node that still knows the old decisions cannot go on with the cluster. It says that it has another history, or that registry states differ, and serves nobody. Records that were acknowledged after the copy was made may be on such nodes only, and older ones too, if the other nodes that had them are gone.

The cluster in turn waits for such a node wherever it counts on what that node has. `autobus shard list --stalled` shows these shards with `decision` or `fence`. They refuse to take records, and new nodes do not change that.

So get the records out first, and give the nodes up only then. **Delete nothing of theirs before the last step.**

**1. Stop every node that knows the old decisions,** as soon as you can: until it notices, it may take over decisions of the real cluster on top of its own. Use `sudo systemctl disable --now autobus`, or it starts again with the machine. Go by the logs, since `autobus node list` in the real cluster can still show such a node as up. Leave none out.

**2. Make a cluster of its own from a copy of each of them,** one after the other, that nobody else reaches. Here it is node 4. On a machine with room for it, copy its directory to `n4`, which must not exist yet. The original stays as it is:

```sh
sudo cp -a /var/lib/autobus/data/. n4
sudo cat n4/meta.ref; echo                 # "No such file" is good. Else it names the `--meta-dir` of the node
sudo cp -a /var/lib/autobus/meta/. n4      # only then: all that is in there goes to `n4`, too
sudo rm -f n4/meta.ref                     # always, or the copy writes to the original `--meta-dir`
sudo chown -R "$USER" n4
autobus local inspect --data ./n4
```

The line `metadata:` has to end with `/n4`. Otherwise `n4/meta.ref` is still there and leads to the original, and `prepare` refuses. **Do not add the `--meta-dir` that it asks for,** since that is the original's. Delete `n4` and copy it again.

The lines that begin with `node 1:` and so on show all nodes that it knows. Name **all of them but itself** as destroyed, also others with the old history. That counts only in this copy. Name none that is not in the list, such as a node that joined the real cluster later: `prepare` refuses it.

```sh
autobus local snapshot-export --data ./n4 --out ./n4.snapshot
autobus local recover-cluster prepare --data ./n4 --snapshot ./n4.snapshot --out ./n4.bundle \
  --voters 4 --confirm-destroyed-voters 1,2,3,5
autobus local recover-cluster install --data ./n4 --bundle ./n4.bundle
```

Once it runs, it deletes what has expired, and no read tells you of that. So have a second terminal wait for it before you start it. The key needs `admin` and `read`:

```sh
export AUTOBUS_SERVER=ws://127.0.0.1:7504      # only in this terminal
until autobus config set --retention 3650d; do sleep 0.2; done
autobus node update 4 --advertise ws://127.0.0.1:7504
```

Now start it in the first one, at an address that only this machine has:

```sh
autobus run --data ./n4 --listen 127.0.0.1:7504 --metrics-listen 127.0.0.1:0
```

**3. Give it empty nodes until there are as many as there are copies.** With fewer it holds records back, and `autobus read` ends in front of them and exits with 3. If `inspect` said `state=draining` for node 4, run `autobus node undrain 4` first, or nobody can join it. For three copies it takes two:

```sh
(umask 077 && autobus token create --ttl 1h --uses 2 > join.tok)
autobus join --data ./e1 --seed ws://127.0.0.1:7504 --advertise ws://127.0.0.1:7505 \
  --listen 127.0.0.1:7505 --token-file ./join.tok --run
autobus join --data ./e2 --seed ws://127.0.0.1:7504 --advertise ws://127.0.0.1:7506 \
  --listen 127.0.0.1:7506 --token-file ./join.tok --run       # in a terminal of its own, too
```

Wait until `autobus shard list --stalled` shows nothing but `id_hold`.

**4. Read everything.** `autobus queue list` in this cluster names the queues: the real one may not know all of them. Read each into a file. Without `--json`, headers, message IDs and times are lost:

```sh
autobus info | grep active_generation
autobus read --json orders > n4.orders.jsonl && tail -n 1 n4.orders.jsonl
```

**You have all of a queue only if the last line is a gap with the reason `cluster_recovery`, and its `next_after` begins with this `active_generation`.** With another generation the gap is from an earlier disaster, and what comes after it is missing. If the command fails, see [a read stops](#a-read-stops). The other gaps of the kind `loss` stand for records that this node does not have, such as those that only the real cluster has, or another of these nodes. There is one exception: the very last records before the voters were set back can count as lost although they are on its disk, since it does not know whether they were acknowledged. No command gives them back, so keep its old directory if that matters.

Then stop this cluster, delete `e1` and `e2`, and do the same with the next node. Several of them can give the same records.

**5. Give the nodes up in the real cluster.** Use its address again from here on. If one of them votes there, let another node vote in its place first, as in [take a node out](#take-a-node-out). Block each of them with `autobus node block 4 --force`. Then do for the shards that wait what [records are lost for good](#records-are-lost-for-good) says: step 1 for each node, then step 2 for what it leaves out with `no_fence`, and step 3 for what several of them had. A shard that goes on waiting with `sequencer_stop` needs the `confirm-stop` from there. After that, `autobus node remove 4 --force` goes through.

**6. Let them join as [new nodes](#add-a-node),** each with an empty directory. Move the old ones aside, that of `--meta-dir` too.

**7. Publish again what is missing in the real cluster.** Read each queue there in the same way, to `real.orders.jsonl`. Compare whole lines, since in two histories the same cursor can stand for two different records:

```sh
cat n4.orders.jsonl n5.orders.jsonl | grep '^{"type":"record"' | sort -t '"' -k 18,18 -k 12,12V | uniq \
  | grep -vxFf real.orders.jsonl > missing.orders.jsonl       # in the order of their times
```

Take out what publishers have sent again meanwhile, and what is older than the retention. Wait until `autobus shard list --stalled` shows nothing, since for one deduplication window the shards take no message IDs. Then publish the rest with their IDs and headers:

```sh
jq -r '"printf %s \(.data_base64 // (.data | @base64)) | base64 -d | autobus pub --stdin " +
  ([(.msg_id // empty | "--id=\(.)"), (.headers[]? | "--header=\(.[0])=\(.[1])"), "--", .subject]
  | @sh)' missing.orders.jsonl | sh -e
```

It prints a cursor for each record and stops at the first one that fails. Then take as many lines out of the file as there are cursors, and run it again. When all are published, you can delete the copies and the old directories.

### A node refuses to start

The last line says why. The most common ones:

| It says | What to do |
|---|---|
| that another process answers with its key, or has run under its identity | the same node runs somewhere else, or this directory is a copy. Find the other one. If this is the copy, delete it and join as a new node |
| that an operator removed it | delete its data directory and join as a new node |
| that a newer version is needed | install the version that the others have |
| `not an initialised data directory: run init first` | is the disk mounted, and is `--data` right? Run `init` only for a new cluster |
| something about the file system | see [machines](#machines). `--allow-unsafe-fs` is for tests only |

## Limits

| What | Limit |
|---|---|
| size of a record | 1 MiB with its headers, which can have 16 KiB |
| shards | 65,536, fixed at `init` |
| the registry of a cluster that a node joins | 4 GiB. That is about 130 epochs on record for each of 65,536 shards, and far out of reach with the default of 256 |
| copies | 1 or 3 |
| client connections to a node | 1,024 |
| requests under way on one connection | 256, or 16 MiB |
| message IDs remembered for a shard | 1,048,576. With the window of 2 minutes that is about 8,700 records with an ID in a second, with one of 10 minutes 1,700. More are refused with `capacity_exhausted`, and records without an ID still go through |
| length of a join token's life | 365 days |

**Speed.** One queue is never faster than one node. Three nodes together on one machine with 8 cores and one SSD, which also ran the publishers, took 16,000 records of 100 bytes in a second, or 9,500 of 8 KB, with three copies of each. At half of that, the middle answer took 2 to 4 ms. Clusters on machines of their own, and spinning disks, have not been measured yet: try it with your own load.

**Not there:** consumers that the server keeps track of, sharing a queue out among workers, wildcards over queues, permissions for single queues, a retention for single queues, and copying old records to a new node. The design lists [what is deferred](design.md#deferred).
