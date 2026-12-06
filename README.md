# UDP Peer-to-Peer File Sharing

A decentralized, Soulseek-inspired file-sharing client written in Python for the CSC 360 Computer Networks final project. Peers discover each other on a local network, browse and search shared directories, and transfer files directly using UDP without a central server.

## Features

- Automatic peer discovery and removal of inactive peers
- Recursive file sharing and expandable folder browsing
- Distributed file and folder search with expandable results
- Unified file and folder downloads preserving directory structure
- Per-file and aggregate progress, transfer status, speed and estimated time remaining
- Resizable Tkinter interface with scrollable panels
- Application-layer reliability using sequence numbers, acknowledgments, timeouts and retransmissions
- SHA-256 and file-size verification before finalizing downloads

## Requirements

- Python 3 with Tkinter
- Two or more computers or virtual machines on the same broadcast-capable IPv4 network
- Ubuntu/Linux recommended; the project was developed for a VMware virtual network
- Wireshark (optional, for protocol analysis)

No third-party Python packages are required.

## Installation

On Ubuntu:

```bash
sudo apt update
sudo apt install python3 python3-tk
```

Clone this repository using its GitHub clone URL, or download and extract the source archive. Open a terminal in the repository and run:

```bash
python3 peer.py
```

The program automatically creates these directories:

```text
~/P2PFileShare/
├── shared/       # Files offered to other peers
└── downloads/    # Received and verified files
```

## Usage

1. Run the program on at least two machines on the same virtual or physical LAN.
2. Place files and folders in `~/P2PFileShare/shared/` on either machine.
3. Wait a few seconds for discovery and file advertisements.
4. Browse the remote file tree or enter a filename or folder name in the search field.
5. Expand a folder to view its contents. Select a file or folder and click **Download Selected File / Folder**.
6. Monitor progress in the search results and Transfers panel. Completed files appear in the downloads directory.

Use only files you own or have permission to share. Sample text files are sufficient for testing.

## Network architecture

Every instance acts as both a client and a server. Background threads handle discovery, advertisements, search requests and incoming transfer requests while Tkinter handles the interface.

```mermaid
flowchart LR
    A[Peer A] <-->|UDP discovery and search| B[Peer B]
    A <-->|UDP file data and ACKs| B
    A <-->|UDP discovery and search| C[Peer C]
    B <-->|UDP discovery and search| C
```

| UDP port | Purpose |
| --- | --- |
| 50000 | Peer discovery broadcasts |
| 50001 | Shared-file advertisements |
| 50002 | Search requests and responses |
| 50003 | Initial download requests |

File data and acknowledgments use dynamically assigned UDP ports after the initial request. Discovery broadcasts occur every 3 seconds, file advertisements every 5 seconds, and peers become eligible for removal after 15 seconds of inactivity.

### Reliable file transfer

UDP does not guarantee delivery, ordering or retransmission. The application implements a stop-and-wait protocol on top of UDP:

1. The receiver sends a `DOWNLOAD_REQUEST` to the selected peer.
2. The sender responds with `TRANSFER_META`, including file size, chunk count and SHA-256 hash.
3. The receiver responds with `ACK_META`.
4. The sender transmits numbered `FILE_CHUNK` messages containing up to 900 bytes of file data encoded in Base64.
5. The receiver acknowledges chunks with `ACK_CHUNK`. Missing acknowledgments trigger retransmission; duplicate chunks are not written twice.
6. The sender sends `TRANSFER_END`. The receiver checks the received size and SHA-256 hash, finalizes the temporary file, and responds with `ACK_END`.

The acknowledgment timeout is one second, with up to eight send attempts per reliable message. SHA-256 detects corruption but does not authenticate the sender.

### Five-layer TCP/IP model

| Layer | Role in this project |
| --- | --- |
| Application | JSON messages, discovery, search, file chunks, ACKs and SHA-256 verification |
| Transport | UDP datagrams and port addressing |
| Network | IPv4 addressing and packet delivery |
| Data link | Virtual Ethernet frames and MAC addressing |
| Physical | Underlying host hardware/network medium; virtual NICs emulate the interface in VMware |

The application uses UDP, not TCP, for peer communication. Lower layers are provided by the operating system and virtual network rather than implemented in Python.

## Wireshark analysis

Capture on the VM network interface. Use this display filter to inspect the fixed service ports:

```text
udp.port >= 50000 && udp.port <= 50003
```

For the full transfer, including dynamically assigned ports, use `udp && ip.addr == <peer-ip>` (replace the placeholder with the actual IPv4 address). Inspect discovery broadcasts, search messages, numbered chunks and acknowledgments. Expand Ethernet, IPv4 and UDP headers to relate the capture to the networking model.

## Configuration

Constants near the top of `peer.py` control service ports, broadcast intervals, chunk size, acknowledgment timeout, retry count and local directory paths. Keep protocol settings consistent across peers.

## Limitations and future work

This is an educational LAN prototype, not a production or Internet-wide sharing service. It does not provide encryption, authenticated identities or NAT traversal. Catalogs and search responses use UDP datagrams and may exceed datagram limits for large libraries. Folder downloads run sequentially; empty directories are not represented by the file catalog. The stop-and-wait protocol prioritizes simplicity over throughput.

Potential improvements include concurrent downloads, upload monitoring, cancellation, retry controls, packet-loss simulation, network statistics and paginated catalogs.

## Project structure

```text
peer.py       # Networking, transfer protocol and Tkinter GUI
README.md     # Setup, usage and protocol documentation
.gitignore    # Local artifacts excluded from version control
```

## Academic context

CSC 360 — Computer Networks final project. Inspired by classic peer-to-peer clients such as Soulseek and LimeWire; not affiliated with either project.
