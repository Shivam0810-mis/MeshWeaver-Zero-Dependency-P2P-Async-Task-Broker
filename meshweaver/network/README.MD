# MeshWeaver Network Module

## Overview
The network module handles TCP server/client, peer registry, discovery, NDJSON framing, heartbeat, peer health, and reconnect handling.

## Connection Flow
1. Peer A starts TCPServer (listens on host:port)
2. Peer B connects via TCPClient
3. HELLO/HELLO_ACK handshake
4. PEER_REGISTER/PEER_REGISTERED registration
5. HEARTBEAT/HEARTBEAT_ACK periodic heartbeat
6. Stale detection marks unhealthy peers
7. Disconnect triggers cleanup + reconnect with backoff

## Message Types
- HELLO / HELLO_ACK — handshake
- PEER_REGISTER / PEER_REGISTERED — registration
- HEARTBEAT / HEARTBEAT_ACK — heartbeat
- ERROR — error response

## Configuration
- host, port — server bind address
- heartbeat_interval — heartbeat frequency (default 5s)
- stale_threshold — stale detection threshold (default 10s)
- max_connections_per_peer — connection limit (default 5)
- dead_peer_threshold — dead peer cleanup threshold (default 60s)
- max_message_size — NDJSON message size limit (default 1MB)

## Running Tests
```powershell
py -3.12 -m unittest discover -s tests -t . -v
```