# Slot routing on the wire

This is the wire contract between a slot-routing server and its clients. grpc-compio's client is one implementation. A Go, Java or Node client can implement it with its stock gRPC library, without forking it.

## Overview

A thread-per-core server keeps each piece of state (a shard, a tenant) on one slot. The server decides which slot owns each call. A call that lands on another slot is handed off to the owner ("hopped"), which costs some CPU and latency but always works.

To skip the hop, a client can learn the owner and send the call there:

1. Each response carries a hint, `compio-owner-slot`, naming the slot that owns the call's key.
2. The client caches it, and opens a connection steered to that slot with `CONNECT slot-K`.
3. Later calls for the same key go on that connection and run on their owner slot, with no hop.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server, any slot
    participant K as Server, slot 3
    C->>S: call for key 7 (ordinary connection)
    S->>K: hop
    K-->>C: response, compio-owner-slot: 3
    C->>S: CONNECT slot-3:50051
    S-->>C: 200, X-Slot-Id: 3, socket moves to slot 3
    C->>K: TLS, HTTP/2, call for key 7, no hop
```

Old clients need nothing new: they ignore the hint, and every call works through the hop.

## The hint: `compio-owner-slot`

```
compio-owner-slot: 3
```

- **Value:** the owner slot, in decimal, counted from 0. Nothing else: no key, no version, no slot count.
- **When:** on any response whose call did not arrive on a connection steered to its owner slot. A call that landed on its owner carries no hint.
- **Where:** in the response headers, or in the trailers when the response is Trailers-Only (an early error). At most once per response.

Client rules:

- Cache `key → slot` per server. The key is the one the client sent with the call; the header doesn't repeat it. Bound the cache (an LRU works).
- Ignore a value that isn't a decimal number. Never fail a call because of the hint.
- A newer hint overwrites the entry.
- The cache fixes itself: a stale entry (the key moved, the server restarted, the entry was evicted) costs one hop, and that hop's hint corrects it. That's why the hint needs no version.

## Steering: `CONNECT slot-K`

A client opens a TCP connection to the server's usual port and, before TLS and HTTP/2, sends:

```
CONNECT slot-<K>:<port> HTTP/1.1\r\n
Host: slot-<K>:<port>\r\n
\r\n
```

- `K` is the slot, in decimal, with no sign and no leading zeros (`slot-0`, `slot-12`, never `slot-012`).
- `<port>` is a decimal port (0 to 65535, no leading zeros). The server accepts any value; send the port you dialed.
- `HTTP/1.0` is accepted too. The server ignores `Host` and other headers, but refuses `Content-Length`, `Transfer-Encoding`, folded header lines and lines that don't end in CRLF.

The server answers:

```
HTTP/1.1 200 OK\r\n
X-Slot-Id: <slot actually serving>\r\n
\r\n
```

Then the connection is ordinary gRPC: TLS (if used) and HTTP/2 start right after the blank line, served on the slot in `X-Slot-Id`.

- **K out of range** (K is not below the server's slot count): still `200`. The connection is served on the slot that accepted it, and `X-Slot-Id` says which. Calls work through the hop.
- **A `200` connection may still be closed** before HTTP/2 starts, for example when slot K is at its connection limit or shutting down. Treat it like a failed dial.
- **Any other target** (`CONNECT example.com:443`, a malformed request, another HTTP version): `HTTP/1.1 400 Bad Request` and the server closes the connection. The server is never an open proxy.
- **Limits:** the request head, including its final `\r\n\r\n`, must be at most 1 KiB, and must arrive within 5 seconds. Otherwise the server closes the connection. A connection that sends nothing at all for 5 seconds is closed too: the server can't tell it from a CONNECT that hasn't started.
- **Not CONNECT:** a connection whose bytes don't start with `CONNECT ` (an HTTP/2 preface, a TLS ClientHello, anything else) is served unchanged. Method names are case-sensitive: `connect ` is not a steering request.

Client rules:

- Read the reply exactly up to the end of its head (`\r\n\r\n`), and not one byte further: the bytes after it belong to TLS or HTTP/2.
- A client may send its TLS ClientHello right after the request, without waiting for the reply. The server keeps those bytes for the steered connection.
- Treat anything but `200` as a failed connection: mark that slot down for a while, with backoff, and send its calls on the ordinary connection.
- If `X-Slot-Id` names another slot than the one you asked for, the server has fewer slots (it restarted smaller, or your hint is stale). The connection works, through the hop, but steering doesn't reach that slot: send its calls on the ordinary connection, and don't dial it again in a loop.
- Through an HTTP proxy, open the proxy's tunnel to the server first, then send `CONNECT slot-K` inside it.
- The TLS server name and `:authority` stay the server's real name, not `slot-K`. Check your library; set an override if it would use the CONNECT target.
- Steer only to a server that sent you a hint. A server without slot routing doesn't understand `CONNECT`.

## HTTP/3: connection IDs that name the slot

`CONNECT` can't come before QUIC, so on HTTP/3 the connection ID carries the slot. A per-slot HTTP/3 server runs one UDP socket per slot on one port (`SO_REUSEPORT`). Every connection ID it issues has this fixed 8-byte layout, after the QUIC-LB draft's plaintext one:

| Bytes | Value |
|---|---|
| 0 | `0x47`: config marker `0b010` in the top 3 bits, then the length of the rest (7) |
| 1-2 | the slot, u16, big endian |
| 3-7 | random |

On Linux, a classic BPF program on the sockets' reuseport group (`SO_ATTACH_REUSEPORT_CBPF`, no privileges needed) reads each datagram's destination connection ID and returns the slot in it as the socket index. The sockets join the group in slot order, so index K is slot K.

- **Short header** (first bit 0): the DCID starts at byte 1.
- **Long header** (first bit 1): the DCID length is byte 5 and the DCID starts at byte 6. Only a length of 8 matches.
- **Anything else:** a DCID without `0x47`, the wrong length, a slot past the server's count, or a datagram too short for its header. The program returns an index past the group's end, so the kernel uses its usual 4-tuple hash. Such datagrams are never dropped.

The slot travels in the connection ID, not the client's address, so a connection stays on its slot when the client's address changes (NAT rebinding, migration). Without the program (other systems, a failed attach), every datagram is hashed, and a client whose address changes can lose its connection.

To steer a new connection to slot K, a client picks its first Initial's destination connection ID in the same layout: `0x47`, K as two big-endian bytes, then 5 random bytes. The server's handshake then hands out IDs that name K. A client that doesn't steer works as on HTTP/2: its random Initial ID is hashed to some slot, and its calls hop. A random ID that happens to match the layout is harmless: every packet of that handshake carries the same ID, so they all reach the same slot.

The hint is the same on HTTP/3: `compio-owner-slot` in the response headers (or the Trailers-Only frame). A call on a connection steered to its owner slot carries no hint.

Client rule: HTTP/3 has no `X-Slot-Id`. If calls on a connection you steered to slot K keep coming back with a hint naming K, steering didn't reach K (the server has fewer slots, or its program isn't attached). Stop steering to K, keep the connection, and send K's calls on the ordinary connection.

## Redirects

When a server's placement says another server owns a call's key, the server doesn't run the call and reads none of its body. It answers Trailers-Only with `grpc-status: 14` (`UNAVAILABLE`) and:

| Trailer | Value | Present |
|---|---|---|
| `grpc-compio-redirect-to` | the owner's `host:port` | always |
| `grpc-compio-redirect-slot` | the slot there, in decimal | when the placement knows it |
| `grpc-compio-redirect-range` | the keys the answer covers: `<lo>..<hi>` (half-open) or `<lo>..` (to the end), lowercase hexadecimal | when the placement knows it |

```
grpc-status: 14
grpc-compio-redirect-to: 10.0.0.3:50051
grpc-compio-redirect-slot: 5
grpc-compio-redirect-range: 4000..8000
```

- A client that follows redirects sends the request header `grpc-compio-redirect: 1`. A server set to forward (`RemoteCalls::Auto`) redirects only such clients and forwards the others' calls; a server set to redirect (the default) answers every client this way.
- A redirected call never ran, so resending it is safe, idempotent or not. A client that doesn't understand the trailers sees an ordinary `UNAVAILABLE`; its retry policy decides.
- A forwarded call carries `grpc-compio-forwarded: 1`. A server never forwards such a call again: it redirects it, and the forwarding server passes that answer back unchanged.

## Client recipes

grpc-compio's `SlotAwareChannel` implements all of this. For Go (grpc-go), Java (grpc-java) and Node (@grpc/grpc-js) clients on their stock libraries, [generic-clients.md](generic-clients.md) has the code: a dialer or proxy setting that sends `CONNECT slot-K`, a connection per slot, and an interceptor that learns the hint.

## What the server never trusts

The client's choice of slot. A client may steer to the wrong slot, keep a stale cache, or steer every connection to slot 0. The server recomputes the owner of every call and hops it when needed, so a wrong choice costs speed, never correctness.
