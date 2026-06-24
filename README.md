# Reliabile protocol over UDP

### Introduction

This project implements a reliable, connection-oriented transport protocol on top of UDP. UDP is used only as the datagram delivery mechanism; reliability, ordering, retransmission, flow control, and connection management are handled by the protocol implemented in the `lib/` directory.

The application layer is simple:

- the client opens an input file;
- the client first sends the file size as a `uint32_t`;
- the client then sends the file contents as a byte stream;
- the server receives the size, receives exactly that many bytes, and writes them to an output file.

The protocol is designed to use the link efficiently by keeping multiple packets in flight. For this reason, both endpoints maintain sliding windows: the sender has a send window, while the receiver has a receive window.

### 1. The structure updated

The protocol uses two packed headers:

- `poli_tcp_data_hdr` for data segments;
- `poli_tcp_ctrl_hdr` for control segments.

Each segment contains a `protocol_id`, a `conn_id`, and a `type`, so received
UDP datagrams can be interpreted as part of this protocol and associated with a
specific connection.

The supported segment types are:

- `TYPE_SYN` - starts a connection;
- `TYPE_SYN_ACK` - confirms the connection request and advertises receiver state;
- `TYPE_ACK` - acknowledges received data and advertises free receiver space;
- `TYPE_DATA` - carries application payload.

Data segments contain:

- `seq_num`, the sequence number of the segment;
- `len`, the number of payload bytes carried by the segment.

ACK segments contain:

- `ack_num`, the next sequence number expected by the receiver;
- `recv_window`, the number of free slots currently available in the receiver window.

In `struct connection` we have added some key fields for this assignment:
- `window sender` and `window client` are the circular buffers (ring buffers) used by two endpoints
- `send_base` represents the sequence number of the oldest packet sent but with NACK flag
- `next_seq_num` tracks the sequence number 
- `last_seq_num` keeps track of up to which packet was physically transmitted on the cable to prevent network spamming
- `remote_window` dictates the maximum limit of in-flight packets the sender is allowed to keep in the air
- `recv_base` represents the network's expectation, meaning the first missing packet that holds back the acknowledgment
- `read_base` is the index from where the main thread extracts valid packets to write them into the file

### 2. Connection Establishment

The protocol uses a three-way handshake inspired by TCP:

1. The client sends a `SYN` segment to the server listening port.
2. The server creates a new UDP socket for that connection and replies with a `SYN_ACK`.
3. The `SYN_ACK` contains the connection id, the receiver window size, and the newly allocated data port.
4. The client sends the final `ACK` to the dedicated data port.
5. After this step, both sides use the dedicated socket for data transfer.

The listening socket remains available for new clients. This allows multiple clients to connect to the server, while each established connection is handled through its own socket and its own protocol state.

If a handshake packet is lost, the endpoint waiting for a reply retransmits the previous control segment. This prevents a lost `SYN`, `SYN_ACK`, or final `ACK` from permanently blocking connection establishment.

### 3. Sliding Window Management

To achieve the optimal throughput and use the network efficiently, both the sender and the receiver allocate ring buffer structures. At the sender, state control is managed by the three vital indices (`next_seq_num`, `send_base`, and `last_seq_num`). At the receiver, the state is delineated between the network acknowledgment index (recv_base) and the consumption index (read_base) from where the application extracts valid data.

### 4. Retransmission and Selective Repeat Optimization

To avoid congestion and bandwidth waste in unstable networks, the Selective Repeat principle is strictly followed. The receiver keeps all out-of-order or advanced packets safely in its memory slots. Timeout is elegantly implemented using a single timer per connection based on kernel interrupts via `timerfd`. If the timer expires due to a lost packet or ACK, the sender takes the conservative measure of retransmitting strictly the packet at the base of the window. Once the base packet reaches the receiver, it accumulates the acknowledgments and slides the window over all the advanced packets saved in the cache, jumping directly to the next logical gap.

### 5. Flow Control

The sender's window is not only limited by the initial BDP or delay calculations. With every received packet, the receiver dynamically counts the occupied slots in its buffer and calculates its remaining absorption capacity. This margin is packaged into a control header and constantly sent back over the wire as the window size value. The sender checks this value before sending new packets from the pending queue and halts the transfer if the receiver shows signs of choking. Well, the Flow control is implemented using the `recv_window` field from ACK segments. After receiving data, the receiver counts how many slots are currently occupied in its receive buffer. The number of free slots is computed as:

```text
free_slots = max_recv_slots - occupied_slots
```

This value is sent back to the sender in every ACK. The sender stores it as `remote_window` and uses it when deciding whether new packets may be transmitted. This mechanism prevents the sender from sending more packets than the receiver can buffer.

### 6. Multiple Connections

The implementation supports multiple simultaneous clients. Each connection has:

- its own UDP socket;
- its own connection id;
- its own sender or receiver state;
- its own mutex;
- its own data and timer file descriptors.

The common helper `recv_message_or_timeout` uses `poll` over all registered connection sockets and timer descriptors. When an event occurs, it identifies the connection associated with that socket and returns the corresponding connection id to the sender or receiver handler. This allows one background handler thread to process events for multiple connections.
