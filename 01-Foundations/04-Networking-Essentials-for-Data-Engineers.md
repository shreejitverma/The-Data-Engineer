---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [computer-systems-for-data-engineers]
est_hours: 2
aliases: [Bandwidth-delay product, BDP, Data egress, Network triage]
sources: [RFC 7323 - TCP Extensions for High Performance https://www.rfc-editor.org/rfc/rfc7323, Mathis Semke Mahdavi Ott - The Macroscopic Behavior of the TCP Congestion Avoidance Algorithm ACM CCR 27(3) 1997, AWS Price List API - AWSDataTransfer us-east-1 offer publication 2026-11-19, AWS S3 pricing - data transfer https://aws.amazon.com/s3/pricing/, AWS VPC pricing - NAT gateway and gateway endpoints https://aws.amazon.com/vpc/pricing/, AWS Architecture Blog - Exploring data transfer costs for AWS managed databases, Google Cloud - VPC network pricing https://cloud.google.com/vpc/network-pricing (read 2026-12-06), AWS Snowball Edge availability change https://docs.aws.amazon.com/snowball/latest/developer-guide/snowball-edge-availability-change.html, Google Cloud Transfer Appliance specifications https://docs.cloud.google.com/transfer-appliance/docs/4.0/specifications]
---

# Networking Essentials for Data Engineers

## TL;DR

- Transfer time is $\text{latency} + \text{size} / \text{throughput}$, and for bulk data the throughput you get is the minimum of link bandwidth, TCP window divided by RTT, the loss limit, and the slowest disk or API on either end.
- The bandwidth-delay product (bandwidth times RTT) is how many bytes must be in flight to fill a link; a single TCP stream whose window is smaller than the BDP cannot use the link, which is why cross-region copies use many parallel streams.
- In the cloud, distance costs money: on AWS us-east-1 (price list of 2026-11-19), cross-AZ traffic is $0.01 per GB in each direction, inter-region $0.02 per GB, and internet egress starts at $0.09 per GB, while S3 to compute in the same Region is free.
- Move the compute to the data, prune and compress before crossing a boundary, and route same-Region object-storage traffic through VPC gateway endpoints rather than NAT gateways.
- Choose online transfer until the arithmetic says it takes weeks; then ship disks.
- Triage a failing pipeline connection layer by layer: DNS, TCP connect, TLS, authentication, then throughput.

## Learning objectives

- Compute transfer time from bandwidth, latency and payload size, including the bandwidth-delay product.
- Estimate the cost of cross-zone and cross-region data movement.
- Choose between pulling over the internet, private links and bulk transfer appliances.
- Triage connectivity failures in pipelines with standard tools.

## Core concepts

The protocols themselves (TCP handshakes and TIME-WAIT, TLS 1.3, DNS, HTTP/2 and HTTP/3, VPC routing) are covered in depth in The-Distinguished-Engineer and linked in Related in the library.
This note keeps the parts a data engineer computes or debugs: how long a copy takes, what it costs, and why a connection fails.

### Four limits on throughput

A bulk transfer over TCP runs at the smallest of several ceilings:

1. **Link bandwidth**: the NIC, VPN, interconnect or instance network allowance.
2. **Window limit**: TCP sends at most one window of unacknowledged bytes per round trip, so one stream's throughput is at most $W / \text{RTT}$.
3. **Loss limit**: TCP congestion control halves its window on loss, so the steady-state rate falls as loss rises.
4. **The endpoints**: disk read and write speed, object-store request rate, source API rate limits, and CPU for TLS, compression and serialization.

```mermaid
flowchart LR
    A[Source disk or API] --> B[Serialize and compress]
    B --> C[TCP stream: window over RTT and loss limit]
    C --> D[Link: NIC, VPN or interconnect]
    D --> E[Sink: object store or warehouse load]
    C -.-> F[Throughput is the minimum along this path]
```

### Bandwidth-delay product

To keep a link of bandwidth $B$ busy across a round trip of $\text{RTT}$, the sender needs $B \times \text{RTT}$ bytes in flight:

$$\text{BDP} = B \times \text{RTT}$$

A 10 Gbit/s path with 70 ms RTT (roughly US east coast to Europe) has a BDP of 87.5 MB.
Without the window-scale option the TCP window field is 16 bits, so the window is at most 64 KiB; RFC 7323 allows a shift of up to 14, for a maximum window of 1 GiB.
Operating systems autotune buffers, but socket buffer caps, middleboxes and applications that set small buffers still limit real transfers.
The practical fix for long fat pipes is parallelism: tools that copy to object storage split files into parts and transfer many in parallel, so the aggregate window covers the BDP even when each stream cannot.

### The loss limit

Mathis, Semke, Mahdavi and Ott (1997) modeled TCP congestion avoidance as a sawtooth: the window grows by one segment per RTT to a peak $W$ and halves on each loss.
One cycle delivers $(W/2)^2 + \frac{1}{2}(W/2)^2 = \frac{3W^2}{8}$ segments, which equals $1/p$ at loss probability $p$, and takes $W/2$ round trips.
Dividing segments by time gives the classic bound:

$$\text{throughput} \approx \frac{\text{MSS}}{\text{RTT}} \sqrt{\frac{3}{2p}}$$

Throughput falls with the square root of loss and linearly with RTT, so a loss rate that is harmless inside one zone cripples a transcontinental copy.
Modern congestion control algorithms (CUBIC, BBR) behave better than this Reno-era model, but the direction holds: long, lossy paths need more streams.

### What distance costs in the cloud

Cloud providers charge for bytes that cross boundaries.
The full economics are in the egress chapter linked below; the numbers a data engineer needs for estimates are these (USD):

| Path | AWS us-east-1 (price list 2026-11-19) | Google Cloud (pricing page read 2026-12-06) |
| :--- | :--- | :--- |
| Same zone, private IP | free | free |
| Cross-zone, same Region | $0.01 per GB, charged in each direction | $0.01 per GiB |
| Inter-region within North America | $0.02 per GB out (to us-west-2), inbound free | $0.02 per GiB |
| Internet egress, first tier | $0.09 per GB for the first 10 TB per month, after a 100 GB monthly free allowance | $0.12 per GiB (Premium Tier, North America) |
| Object storage to compute in the same Region | free (S3) | free |

Three structural traps follow from the table:

- **Cross-AZ replication and shuffles.**
  Multi-AZ Kafka clusters replicate every byte across zones, and Spark or Trino clusters spread across zones pay cross-AZ rates on every shuffle; consumers that fetch from a replica in their own zone (Kafka's rack-aware fetching) avoid part of it.
- **NAT gateways.**
  S3 to EC2 in the same Region is free, but if private subnets reach S3 through a NAT gateway, every byte is billed as NAT data processing ($0.045 per GB in AWS's US East (Ohio) pricing example); a gateway VPC endpoint has no hourly or data processing charge.
- **Egress to SaaS and other clouds.**
  Reverse ETL, BI extracts and multi-cloud copies leave the provider and pay internet egress rates.

The cost strategy is the same as the speed strategy: move the computation to the data, filter and compress before a boundary, and keep producers, brokers and consumers in the same zone where the availability design allows it.
Broader cost levers are in [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md).

### Choosing a transfer path

| Option | When it fits | Cost driver |
| :--- | :--- | :--- |
| Public internet with TLS | Small and medium volumes, SaaS APIs, partners | Internet egress at the source; throughput varies |
| Site-to-site VPN | Steady modest volumes from on-premises | VPN hourly fee; throughput capped by the VPN tunnels |
| Dedicated interconnect (Direct Connect, Cloud Interconnect, ExpressRoute) | Large recurring transfers that need predictable latency | Port hours plus a lower per-GB transfer rate; provisioning takes lead time |
| Private service endpoints (PrivateLink, Private Service Connect) | Reaching a vendor or another VPC without the internet | Hourly endpoint plus per-GB processing |
| Managed online copy (AWS DataSync, Storage Transfer Service) | Bulk copies with retries, verification and scheduling | Per-GB service fee plus network |
| Shipped appliance | Hundreds of terabytes over a link that would take weeks | Device fee and shipping; days in transit |

The appliance market changes, so check availability before planning around one: AWS Snowball Edge stopped accepting new customers (end of sale 7 November 2025), and AWS points new customers to DataSync, the AWS Data Transfer Terminal or partners, while Google's current Transfer Appliance models hold 40 TB and 300 TB.
The decision is arithmetic, shown in Example 4.

### Triage: a failing connection, layer by layer

Pipelines fail on the network in a few recurring ways, and each layer has a tool that answers one question:

```mermaid
flowchart TD
    A[Task fails talking to a source or sink] --> B{Name resolves?}
    B -- no --> B1[DNS: private zone, resolver, typo, split horizon]
    B -- yes --> C{TCP connect succeeds?}
    C -- times out --> C1[Firewall, security group, NACL, route or private endpoint missing]
    C -- refused --> C2[Host up, nothing listening on that port]
    C -- yes --> D{TLS handshake succeeds?}
    D -- no --> D1[Certificate chain, hostname mismatch, clock skew, proxy interception]
    D -- yes --> E{Authenticated?}
    E -- no --> E1[Credentials, token expiry, IP allowlist]
    E -- yes --> F{Fast enough?}
    F -- no --> F1[Window over RTT, loss, parallelism, rate limits, source disk]
```

A connect timeout and a connection refused mean different things: a timeout means packets are silently dropped (firewall or routing), a refusal means a host answered with a reset because nothing listens there.
Intermittent failures under load are often not the network at all: connection pool exhaustion, NAT gateway port exhaustion, DNS caching of a failed-over endpoint, or source rate limiting.

| Question | Tool |
| :--- | :--- |
| What does this name resolve to from here? | `dig +short host`, `getent hosts host` |
| Can I open TCP to the port? | `nc -vz host port` |
| Does TLS succeed and which certificate is served? | `openssl s_client -connect host:443 -servername host` |
| Where does the time go in one HTTP request? | `curl -w` with timing variables |
| Where is the path slow or lossy? | `mtr host` or `traceroute host` |
| Which sockets are open and how many retransmits? | `ss -ti` on Linux |

## Worked examples

All numbers come from `net.py` (plain Python, deterministic) unless stated.

### Example 1: how long does 10 TB take?

At 80% link efficiency, $t = \frac{10^{13} \times 8}{B \times 0.8}$:

| Link | Hours | Days |
| :--- | ---: | ---: |
| 100 Mbit/s | 277.8 | 11.57 |
| 1 Gbit/s | 27.8 | 1.16 |
| 10 Gbit/s | 2.8 | 0.12 |
| 100 Gbit/s | 0.3 | 0.01 |

Memorize one anchor: 1 Gbit/s moves about 8.6 TB per day at 80% efficiency (10.8 TB at full line rate), so 10 TB does not fit in a day, and every other row scales from it.

### Example 2: one stream across an ocean

Bandwidth-delay product for a 10 Gbit/s link:

| RTT | BDP |
| ---: | ---: |
| 1 ms | 1.25 MB |
| 10 ms | 12.50 MB |
| 70 ms | 87.50 MB |
| 150 ms | 187.50 MB |

Window-limited throughput of one stream, $W / \text{RTT}$:

| Window | RTT 1 ms | RTT 70 ms |
| :--- | ---: | ---: |
| 64 KiB (no window scaling) | 524.3 Mbit/s | 7.5 Mbit/s |
| 4 MiB | 33554.4 Mbit/s | 479.3 Mbit/s |
| 128 MiB | 1073741.8 Mbit/s | 15339.2 Mbit/s |

A stream with a 4 MiB window that fills a 10 Gbit/s link inside a zone delivers 479 Mbit/s across a 70 ms path, so filling the link takes $\lceil 10000 / 479.3 \rceil = 21$ parallel streams.
That is why a single `scp` crawls between continents while a multi-part object-store copy does not.

### Example 3: loss hurts long paths most

Mathis bound with MSS 1460 bytes:

| RTT | Loss $10^{-6}$ | Loss $10^{-4}$ | Loss $10^{-2}$ |
| ---: | ---: | ---: | ---: |
| 1 ms | 14305.0 Mbit/s | 1430.5 Mbit/s | 143.1 Mbit/s |
| 70 ms | 204.4 Mbit/s | 20.4 Mbit/s | 2.0 Mbit/s |

At 1 ms and $10^{-6}$ loss the bound exceeds a 10 Gbit/s link, so the link is the limit; at 70 ms the same loss caps one stream at 204 Mbit/s.
A 0.01% loss rate, invisible in most dashboards, limits a transatlantic stream to about 20 Mbit/s.

### Example 4: what a data movement plan costs

Using the AWS us-east-1 price list published 2026-11-19, whose tiers count 10 TB as 10,240 GB (excerpt of `net.py`):

```python
def internet_egress(gb):
    tiers = [(10_240, 0.09), (40_960, 0.085), (102_400, 0.07), (math.inf, 0.05)]
    ...
internet_egress(20_480)            # 20 TB to a partner per month
51_200 * 0.02                      # 50 TB one-off copy us-east-1 -> eu-west-1
5 * 1024 * 30 * (0.01 + 0.01)      # 5 TB/day crossing AZs for 30 days, billed out and in
```

```text
internet egress 20 TB/month (20,480 GB, ignoring the 100 GB free tier): $1,792.00
inter-region us-east-1 -> eu-west-1, 50 TB one-off (51,200 GB at $0.02): $1,024.00
cross-AZ 5 TB/day for 30 days at $0.01 out + $0.01 in: $3,072.00/month
```

The recurring cross-AZ bill is larger than the one-off cross-region migration, and it never appears in an architecture diagram.
A Kafka cluster with replication factor 3 across three zones sends two cross-zone copies of every produced byte, before any consumer reads it from another zone.

Online versus offline for 500 TB at 80% efficiency:

| Link | Days |
| :--- | ---: |
| 1 Gbit/s | 57.9 |
| 10 Gbit/s | 5.8 |

At 1 Gbit/s two months of saturated uplink is usually unacceptable, so an appliance or a temporary interconnect wins; at 10 Gbit/s six days online is usually fine, as long as the source disks and the copy tool can sustain it.
Remember to add the time to catch up on changes made during the copy, which is why migrations pair a bulk copy with [change data capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md).

### Example 5: where an HTTP extraction spends its time

One real request from this machine to the PyPI simple index on 2026-12-06:

```sh
curl -s -o /dev/null -w 'dns=%{time_namelookup}s connect=%{time_connect}s tls=%{time_appconnect}s first_byte=%{time_starttransfer}s total=%{time_total}s bytes=%{size_download} speed=%{speed_download}B/s\n' https://pypi.org/simple/
```

```text
dns=0.003838s connect=0.052881s tls=0.070407s first_byte=0.087495s total=7.709307s bytes=49510420 speed=6422171B/s
```

The timers are cumulative from the start of the request.
DNS took 4 ms, TCP connect about 49 ms more (one RTT), TLS 18 ms more, and the server answered 17 ms after that, so setup and server time were 87 ms of the 7.7 s.
The remaining 7.6 s moved 49.5 MB at about 6.4 MB/s (51 Mbit/s), so this request is throughput-bound, not latency-bound: parallelism or a faster path helps, while connection reuse barely would.
For an API extraction of thousands of small pages the opposite holds, and reusing connections (HTTP keep-alive, a session object) removes the connect and TLS cost from every page; see [API Extraction Pipelines](../07-Ingestion-and-Integration/05-API-Extraction-Pipelines.md).

A port check shows the timeout signature of filtered traffic:

```text
$ nc -vz -G 5 pypi.org 443
Connection to pypi.org port 443 [tcp/https] succeeded!
$ nc -vz -G 3 pypi.org 5432
nc: connectx to pypi.org port 5432 (tcp) failed: Operation timed out
```

Port 5432 is not refused but silently dropped, which points to filtering on the path, the same signature as a missing security-group rule in front of a warehouse or database.

## Pitfalls

- Planning a migration from link bandwidth alone, ignoring the window limit, loss and the source disks.
- Copying across regions with one stream (`scp`, a single-threaded client) and blaming the network.
- Placing a multi-zone compute cluster or Kafka cluster without counting cross-AZ transfer in the budget.
- Sending same-Region S3 traffic through a NAT gateway instead of a gateway endpoint.
- Reading data in one cloud or Region and writing it to another on every run, when the job could run where the data lives.
- Treating every timeout as a network outage when it is connection-pool or NAT port exhaustion, or a source API rate limit.
- Caching a DNS answer in a long-lived process, so a database failover to a new IP is never seen.
- Forgetting that TLS validation fails when a container's clock is wrong or its CA bundle is outdated.

## Interview questions

> [!question]- found-net-bdp | What is the bandwidth-delay product and why does it matter for bulk copies?
> It is bandwidth times RTT, the bytes that must be in flight to keep the link busy.
> If a stream's window is smaller than the BDP, the stream is limited to window over RTT regardless of link speed.
> At 10 Gbit/s and 70 ms the BDP is 87.5 MB.

> [!question]- found-net-single-stream | A copy from us-east-1 to Europe runs at 480 Mbit/s on a 10 Gbit/s link. What do you do?
> Run many streams in parallel, for example a multi-part object copy with about 21 concurrent parts.
> A 4 MiB window over 70 ms caps one stream at 479 Mbit/s, so only parallelism or larger windows fill the link.

> [!question]- found-net-loss | Why does packet loss hurt a cross-region transfer far more than an intra-zone one?
> TCP throughput is roughly MSS over RTT times the square root of 3/(2p).
> It falls linearly with RTT, so at the same loss rate a 70 ms path gets one seventieth of the throughput of a 1 ms path.

> [!question]- found-net-10tb-day | Roughly how much data can a 1 Gbit/s link move per day?
> About 8.6 TB at 80% efficiency (1 Gbit/s for 86,400 s is 10.8 TB at line rate), so 10 TB takes 27.8 hours and does not fit in a day.
> Scale linearly from that anchor for other link speeds.

> [!question]- found-net-cross-az | Why can cross-AZ traffic cost more than a cross-region migration?
> It is recurring: replication, shuffles and consumers crossing zones pay $0.01 per GB in each direction on AWS every day.
> 5 TB a day for a month costs $3,072, more than a one-off 50 TB inter-region copy at $1,024.

> [!question]- found-net-nat-endpoint | Your EC2 jobs read S3 in the same Region and the bill shows large NAT gateway charges. Why, and what is the fix?
> Traffic from private subnets to S3 goes through the NAT gateway, which bills data processing per GB even though S3 to EC2 transfer itself is free.
> Add an S3 gateway VPC endpoint, which has no hourly or data processing charge.

> [!question]- found-net-appliance | When do you ship disks instead of copying online?
> When the online copy would take longer than the project can wait, typically weeks.
> 500 TB takes 57.9 days at 1 Gbit/s but 5.8 days at 10 Gbit/s, so the answer depends on the link, not the volume alone.

> [!question]- found-net-timeout-vs-refused | A connection to a warehouse times out, while another host gets connection refused. What does each tell you?
> A timeout means packets are dropped silently, pointing to a firewall, security group, route or missing private endpoint.
> A refusal means the host answered with a reset because nothing listens on that port.

> [!question]- found-net-curl-timing | How do you tell whether a slow HTTP extraction is latency-bound or throughput-bound?
> Use `curl -w` timers: if connect, TLS and first byte dominate, reuse connections and batch requests.
> If the transfer after the first byte dominates, add parallelism or a faster path.

## Further reading

- RFC 7323, [TCP Extensions for High Performance](https://www.rfc-editor.org/rfc/rfc7323) - window scaling and the 1 GiB maximum window.
- Matthew Mathis, Jeffrey Semke, Jamshid Mahdavi and Teunis Ott, "The Macroscopic Behavior of the TCP Congestion Avoidance Algorithm", ACM SIGCOMM CCR 27(3), 1997.
- AWS, [Amazon S3 pricing](https://aws.amazon.com/s3/pricing/) and [Amazon VPC pricing](https://aws.amazon.com/vpc/pricing/) - transfer, NAT gateway and endpoint charges.
- Google Cloud, [VPC network pricing](https://cloud.google.com/vpc/network-pricing).
- [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md) and [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md) - using these numbers in designs.

## Related in the library

- [TCP Connection Lifecycle, Keep-Alive and TIME-WAIT](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/02-TLS-Connections-and-Intermediaries/TCP-Connection-Lifecycle-Keep-Alive-and-TIME-WAIT.md) - TCP connection states, keep-alive and port exhaustion.
- [TLS 1.3 Handshake, Cipher Suites and ALPN](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/02-TLS-Connections-and-Intermediaries/TLS-1-3-Handshake-Cipher-Suites-and-ALPN-RFC-9846.md) - the TLS handshake in depth.
- [DNS from the Shell with dig and getent](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/11-Networking-and-SSH/DNS-from-the-Shell-dig-and-getent.md) - resolving and debugging names.
- [tcpdump and tshark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/11-Networking-and-SSH/tcpdump-and-tshark.md) - packet-level debugging when the triage table is not enough.
- [VPC Networking Internals](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_03_VPC_Networking_Internals.md) - subnets, route tables, NAT and endpoints on AWS.
- [Network Egress Economics and Optimization](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_09_FinOps_and_Cloud_Economics/Chapter_04_Network_Egress_Economics_and_Optimization.md) - the full egress pricing model and optimization levers.
- [Cookies, DNS and TCP](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/Computer-Networks/notes/03-cookies-dns-tcp.md) - DNS and TCP fundamentals.
- [HTTP Evolution: HTTP/1.1, HTTP/2 and HTTP/3](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/04-APIs-and-Protocols/HTTP-Evolution-HTTP1-HTTP2-HTTP3.md) - multiplexing and QUIC.
- [Public-Key Crypto and TLS](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/Computer-Science-Canon/Public-Key-Crypto-and-TLS.md) - the cryptography under TLS.
