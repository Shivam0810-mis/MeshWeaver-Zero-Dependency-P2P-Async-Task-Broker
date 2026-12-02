# MeshWeaver Shared Communication Protocol

## 1. Overview

MeshWeaver uses a shared JSON message structure to define communication between its components and participating peers.

The intended communication design uses newline-delimited JSON (NDJSON) over TCP. Each message is represented as a JSON object separated by a newline delimiter.

The shared message structure ensures consistency between components developed by different team members.

**Implementation note:** The message model and broker-side dispatch interface are implemented. However, the complete TCP/NDJSON communication flow and distributed peer-to-peer execution are not yet verified.

## 2. Message Structure

Every message follows the shared structure:

| Field | Description |
|---|---|
| `message_id` | Message identifier; generated as a UUID by default. |
| `message_type` | Type of operation being represented. |
| `sender_id` | Identifier of the sending peer. |
| `payload` | Message-specific data represented as a JSON object. |
| `timestamp` | Message creation timestamp; defaults to UTC ISO format. |
| `version` | Protocol version; currently fixed at `1`. |

### Message Contract

- `message_id` defaults to a generated UUID. The model only checks that the supplied value is non-empty; it does not enforce UUID format or global uniqueness.
- `message_type` must match a value defined in the shared `MessageType` enum.
- `sender_id` must be a non-empty string.
- `payload` must be a dictionary.
- `timestamp` defaults to the current UTC time in ISO format. Custom timestamp values are not format-validated by the model.
- `version` must equal `1`.

The `Message` model provides serialization and deserialization through `to_dict()` and `from_dict()`.

When using `from_dict()`, only `message_type` and `sender_id` are required. Other fields receive defaults when omitted.

## 3. Supported Message Types

The shared `MessageType` enum defines the following ten message types:

| Message Type | Purpose |
|---|---|
| `HELLO` | Initial peer introduction. |
| `HEARTBEAT` | Peer availability signal. |
| `PEER_LIST` | Exchange peer information. |
| `TASK_SUBMIT` | Submit a task to a worker. |
| `TASK_ACK` | Acknowledge task acceptance. |
| `TASK_REJECT` | Reject a submitted task. |
| `TASK_STARTED` | Report that task execution has started. |
| `TASK_RESULT` | Return successful task output. |
| `TASK_FAILED` | Report task execution failure. |
| `STATUS_REQUEST` | Request node status. |

All message types must use the names defined in the shared `MessageType` enum.

### 3.1 Current Broker Dispatcher Support

The currently inspected `DispatchBroker` implementation supports the following behavior:

| Message Type | Current Broker Behavior |
|---|---|
| `TASK_SUBMIT` | Sends task assignment messages through the transport interface. |
| `TASK_ACK` | Accepts the assignment and moves the task from `ASSIGNING` to `ASSIGNED`. |
| `TASK_STARTED` | Moves an accepted task from `ASSIGNED` to `RUNNING`. |
| `TASK_RESULT` | Marks the task as `COMPLETED` and releases its local capacity reservation. |
| `TASK_REJECT` | Not handled by the inspected `handle_message()` implementation. |
| `TASK_FAILED` | Not handled by the inspected `handle_message()` implementation. |
| `HELLO` | Complete handling not verified. |
| `HEARTBEAT` | Complete handling not verified. |
| `PEER_LIST` | Complete handling not verified. |
| `STATUS_REQUEST` | Complete handling not verified. |

Duplicate acknowledgements are handled idempotently while an assignment remains active. Messages from an incorrect peer or messages containing invalid assignment identifiers are rejected.

### 3.2 Outbound TASK_SUBMIT Payload

The inspected dispatcher constructs a `TASK_SUBMIT` message containing:

| Payload Field | Description |
|---|---|
| `assignment_id` | Identifier of the task assignment. |
| `task_id` | Identifier of the submitted task. |
| `name` | Registered task name. |
| `args` | Positional task arguments. |
| `kwargs` | Keyword task arguments. |
| `attempt_number` | Current execution attempt number. |
| `max_attempts` | Maximum permitted task attempts. |
| `assigned_at` | Assignment creation timestamp in ISO format. |

The message sender is the broker's configured `node_id`.

### 3.3 Broker Task Lifecycle

The currently verified broker-side lifecycle is:

1. A task is submitted and queued.
2. The dispatcher selects an eligible peer.
3. The dispatcher creates an assignment and sends `TASK_SUBMIT`.
4. Successful transport submission moves the task into `ASSIGNING`.
5. `TASK_ACK` moves it into `ASSIGNED`.
6. `TASK_STARTED` moves it into `RUNNING`.
7. `TASK_RESULT` moves it into `COMPLETED` and releases the reservation.

If sending the message fails, the dispatcher rolls back the assignment, releases its local reservation and requeues the task.

**Important:** The inspected `TASK_RESULT` handler completes the task but does not persist or process the result payload. Complete worker-to-broker result handling is not yet established.

## 4. Message Exchange Format

The intended MeshWeaver communication format uses JSON messages with NDJSON framing over TCP.

Each message must be represented as a JSON object and terminated by a newline delimiter.

The message envelope remains consistent across message types. Only the contents of the `payload` field vary according to the operation.

### 4.1 Transport Interface

The broker defines a `TaskTransportProtocol` interface:

```python
async def send_message(peer_id: str, message: Message) -> None:
    ...
```

This interface defines the asynchronous boundary through which the broker sends shared protocol messages to peers.

The actual asyncio TCP/NDJSON transport is assigned to Member 1. The inspected interface does not itself implement socket connections, message framing, message reception or peer discovery.

Broker dispatcher tests use a fake asynchronous transport to verify dispatch behavior without requiring real network communication.

### 4.2 Serialization

The shared `Message` model supports:

- `to_dict()` for converting messages into dictionaries.
- `from_dict()` for reconstructing messages from dictionaries.

JSON serialization and deserialization are tested using a JSON round-trip.

This verifies the shared message contract, but does not establish that actual NDJSON-over-TCP communication works.

### 4.3 Delivery and Retry Considerations

The dispatcher maintains local assignment and capacity reservations.

A failed transport send causes the assignment to be rolled back and the task to be requeued.

The dispatcher design documents at-least-once execution behavior. A lost acknowledgement can potentially result in a task being executed more than once.

Therefore, the current design does not guarantee exactly-once execution.

Specific payload structures and communication behavior must be coordinated between the relevant sender and receiver implementations.

## 5. Configuration Fields

The default configuration is defined in:

`meshweaver/config/default_config.json`

| Field | Default Value | Description |
|---|---|---|
| `node_id` | `meshweaver-node-1` | Node identifier. |
| `host` | `127.0.0.1` | Network host address. |
| `port` | `5000` | Network port. |
| `peers` | `[]` | Known peer addresses. |
| `database_path` | `meshweaver.db` | SQLite database location. |
| `max_concurrent_tasks` | `5` | Maximum concurrent tasks. |
| `heartbeat_interval` | `30` | Heartbeat interval in seconds. |
| `max_message_bytes` | `1048576` | Maximum message size in bytes. |
| `protocol_version` | `1` | Protocol version. |

### 5.1 Configuration Loading

Configuration loading is implemented in `meshweaver/config/loader.py`.

The loader:

- Reads a JSON configuration file.
- Uses the default configuration path when no custom path is provided.
- Raises `ConfigurationError` if the file is missing.
- Raises `ConfigurationError` if the JSON is invalid.
- Raises `ConfigurationError` if the root JSON value is not an object.

**Current limitation:** The inspected loader does not validate individual configuration keys, data types, required fields or value ranges.

The configuration values above represent the supplied defaults, not proof that every setting is actively enforced by the running application.

## 6. Team Contract

- All members must use the shared message structure.
- Message types must follow the shared `MessageType` enum.
- The message envelope fields must remain consistent.
- Payload structures should be coordinated between the members implementing the sender and receiver.
- New message types or changes to existing fields must be discussed before implementation.
- Changes must maintain compatibility across project components.
- Network transport and worker protocol integration must be coordinated with the corresponding team members.

## 7. Implementation Boundary

The shared message model defines the message structure and JSON serialization/deserialization contract.

The broker dispatcher implements outbound `TASK_SUBMIT` message creation and handling of `TASK_ACK`, `TASK_STARTED` and `TASK_RESULT` messages through its transport abstraction.

The worker implementation currently supports task-handler registration, synchronous execution and asynchronous execution. The inspected `worker/worker.py` does not implement protocol-message reception or sending broker responses.

The transport interface defines the integration boundary for sending messages, while the actual TCP/NDJSON transport remains a separate implementation responsibility.

The current tests verify shared message serialization, broker dispatch behavior using fake transport, broker-side task lifecycle handling and local worker execution.

They do not establish complete network communication, live peer discovery, worker-to-broker protocol integration or real distributed peer-to-peer task execution.

Defining a shared protocol contract does not, by itself, mean that the complete communication system has been implemented.
