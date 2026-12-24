# webrtc-proxy

`webrtc-proxy` lets a WebRTC-aware client stream directly from a machine
that can reach your HTTP server. The server itself doesn't need to support
WebRTC.

The client and proxy exchange connection details over HTTP or HTTPS, then try
to connect directly. The client sends HTTP requests and WebSocket messages
over that connection. The proxy forwards them to the server (the *upstream*)
and streams the replies back. HTTP byte ranges work, so a player can seek
without downloading the whole file.

## Quick start

With Go 1.26 or newer, run this from the repository root. Replace
`http://127.0.0.1:8080` with the address of your HTTP server:

```bash
go run . -upstream http://127.0.0.1:8080 -listen 127.0.0.1:8090
```

In a second terminal, check that signaling is available:

```bash
curl http://127.0.0.1:8090/webrtc/info
```

You should see JSON containing `iceServers`. Point a client implementing the
[client protocol](#client-protocol) at `http://127.0.0.1:8090`. The proxy
doesn't require any changes to your upstream server.

**Getting `403` at `/` is normal.** The proxy only accepts signaling requests
over HTTP by default. Add `-allow-http-proxy` to also serve ordinary HTTP and
WebSocket clients. Those requests go through the signaling listener and can
carry the full media stream.

## Docker

On Linux, host networking lets the proxy reach a local upstream and advertise
the host's network addresses directly:

```bash
docker run --rm --network host ghcr.io/ntnj/webrtc-proxy:latest \
  -upstream http://127.0.0.1:8080 -listen 127.0.0.1:8090
```

To persist `-tunwg` keys, mount a named volume at `/data`.
To publish an image, select **Actions → Docker Image → Run workflow**.
The [workflow](.github/workflows/docker.yml) publishes Linux AMD64 and ARM64
images to GHCR tagged `latest` and the commit's UTC date (`YYMMDD`).

## Connect from another network

The client needs **two things**: a reachable signaling URL and a working
network path to the proxy. A successful `/webrtc/info` request only checks
the first.

For signaling, put the HTTP listener behind HTTPS or use
[tunwg](https://github.com/ntnj/tunwg) and copy the HTTPS URL from the log:

```bash
go run . -upstream http://127.0.0.1:8080 -tunwg \
  -ice-udp-port 8091 -ice-tcp-listen :8091
```

The proxy doesn't authenticate connecting peers. Protect public signaling
and keep authentication enabled on the upstream.

For the direct connection, WebRTC uses ICE to try available routes:

- **UDP:** The example shares UDP port 8091 across peers for direct host
  connections. STUN uses separate dynamic sockets to discover public
  addresses. It doesn't relay traffic.
- **TCP:** The example also tries to listen on TCP port 8091 over IPv4 and
  IPv6. The client must support ICE-TCP. This isn't an HTTPS port.
- **Port forwarding:** If needed, allow UDP and TCP separately and forward
  each port to the same port on the proxy. The client also needs a reachable
  address for the proxy. See `-nat-1to1-ips` below.
- **If neither works:** The signaling tunnel doesn't relay WebRTC traffic.
  The proxy doesn't currently support authenticated TURN relays. Check the
  proxy log for `selected ICE pair`, or use `chrome://webrtc-internals` or
  `about:webrtc` to see which route, if any, connected.

## Options

- `-upstream` (required): HTTP or HTTPS server URL. An optional path prefix
  applies to both HTTP and WebSocket requests.
- `-listen` (default `:0`): HTTP signaling address. `:0` asks the OS to pick a
  port on all interfaces. The proxy prints the address at startup.
- `-tunwg`: use a tunwg listener instead of `-listen`. Set its name with
  `-tunwg-name` (default `webrtc-proxy`).
- `-ice-udp-port` (default `0`): shared UDP port for host candidates. Leave
  at `0` for dynamic ports. A fixed port must be available at startup.
- `-ice-tcp-listen` (default `:0`): passive ICE-TCP listener. Use `:port` to
  try both address families, a specific address to restrict it, or `""` to disable it.
- `-stun` (default `stun:stun.l.google.com:19302`): comma-separated STUN URLs.
  `-stun ""` disables STUN on the proxy and returns an empty list to clients.
- `-nat-1to1-ips` (default unset): replace advertised host addresses with
  external IPs for a port-preserving 1:1 mapping. This doesn't open ports
  or configure your router, and can replace addresses that worked on the LAN.
- `-allow-http-proxy` (default off): also forward non-signaling HTTP and WebSocket requests.
- `-max-peers` (default `64`): concurrent peer limit, including pending offers.
  New offers receive HTTP `503` with `Retry-After` when all slots are in use.

## Client protocol

1. `GET /webrtc/info` returns `{"iceServers":[...]}`. Use the list to create
   an `RTCPeerConnection`. Create a `control` data channel before making the offer.
2. Gather ICE candidates and `POST` `{"type":"offer","sdp":"..."}` as JSON to
   `/webrtc/offer`. Apply the returned `type` and `sdp` as the remote answer.
   The response also includes a `sessionId` for matching log entries. There
   is no separate endpoint for sending later candidates. Wait for `control`
   to open before starting requests.
3. Use reliable, ordered data channels on that connection. Send JSON as text
   and HTTP body chunks as binary messages. Paths start with `/` and include
   the query string. Headers are arrays of `[name, value]` pairs.

**`control`** stays open. Send `{"type":"ping"}` for a `{"type":"pong"}` reply.
The proxy echoes the `ts` field if supplied.

**`http:<id>`** handles one request. Start with a text message like this:

```json
{"method":"GET","path":"/file","headers":[],"hasBody":false,"responseWindow":1048576}
```

If `hasBody` is true, send the body in chunks followed by `{"eof":true}`.
The proxy replies with `{status, statusText, headers}`, chunks of up to 32 KiB,
then `{"eof":true}`. An `{"error":"..."}` message signals failure. Close the
channel when done or to cancel the request.

Every request must set `responseWindow` to an integer from 1 to 1,048,576
bytes. The proxy pauses when it has sent that many unconsumed body bytes.
Return credit as the application reads the data. For example, with the
1 MiB window above, send `{"credit":524288}` after consuming each 512 KiB.
Only body bytes count toward the window.

**`ws:<id>`** handles one WebSocket. Send `{"path":"/ws"}` and wait
for `{"open":true}` before sending messages. The proxy bridges text and binary
messages until either side closes. Each must fit in a single negotiated
data channel message. A failed connection returns `{"error":"..."}`.

## Tests

The local tests use an in-process upstream and Pion peers without STUN.
They cover signaling, peer limits, ICE listeners, direct HTTP rejection,
GET, byte ranges, flow control, POST and WebSocket echo. They don't test
browser behavior or NAT traversal.

```bash
go test -v ./...
```
