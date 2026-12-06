
# Version 8.1 - UDP Peer-to-Peer File Sharing
# Includes peer discovery, recursive file sharing, searching,
# file/folder search, unified downloads, progress reporting,
# reliable UDP file transfers, acknowledgments, retransmissions,
# and SHA-256 integrity verification.

import os
import json
import time
import uuid
import socket
import threading
import hashlib
import base64
import tkinter as tk
from tkinter import ttk, messagebox

# --------------------------------------------------
# Configuration
# --------------------------------------------------

DISCOVERY_PORT = 50000
FILE_PORT = 50001
SEARCH_PORT = 50002
TRANSFER_PORT = 50003

BROADCAST_INTERVAL = 3
FILE_AD_INTERVAL = 5
PEER_TIMEOUT = 15

CHUNK_SIZE = 900
ACK_TIMEOUT = 1.0
MAX_RETRIES = 8

SHARED_FOLDER = os.path.expanduser("~/P2PFileShare/shared")
DOWNLOAD_FOLDER = os.path.expanduser("~/P2PFileShare/downloads")

PEER_ID = str(uuid.uuid4())
HOSTNAME = socket.gethostname()

peers = {}
remote_files = {}
search_results = {}
search_tree_data = {}
peer_tree_data = {}

current_search_id = None

root = None
peer_tree = None
search_tree = None
status_label = None
search_entry = None
progress_bar = None
progress_label = None

lock = threading.Lock()
active_transfers = set()
download_job_lock = threading.Lock()

os.makedirs(SHARED_FOLDER, exist_ok=True)
os.makedirs(DOWNLOAD_FOLDER, exist_ok=True)


# --------------------------------------------------
# General helpers
# --------------------------------------------------

def get_local_ip():
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.connect(("8.8.8.8", 80))
        ip = sock.getsockname()[0]
        sock.close()
        return ip
    except OSError:
        return "127.0.0.1"


LOCAL_IP = get_local_ip()


def set_status(message):
    if root:
        root.after(0, lambda: status_label.config(text=message))


def broadcast_message(message, port):
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)

        sock.sendto(
            json.dumps(message).encode("utf-8"),
            ("255.255.255.255", port)
        )

        sock.close()

    except OSError as error:
        print("Broadcast error:", error)


def valid_relative_path(path, filename=None):
    if not isinstance(path, str) or not path:
        return False

    normalized = path.replace("\\", "/")

    if normalized.startswith("/"):
        return False

    parts = normalized.split("/")

    if any(part in ("", ".", "..") for part in parts):
        return False

    if filename is not None:
        if not isinstance(filename, str):
            return False

        if os.path.basename(normalized) != filename:
            return False

    return True


def safe_file_path(base_folder, relative_path):
    if not valid_relative_path(relative_path):
        return None

    base = os.path.realpath(base_folder)
    target = os.path.realpath(
        os.path.join(base, *relative_path.split("/"))
    )

    if os.path.commonpath([base, target]) != base:
        return None

    return target


def sha256_file(filepath):
    digest = hashlib.sha256()

    with open(filepath, "rb") as file:
        while True:
            data = file.read(1024 * 1024)

            if not data:
                break

            digest.update(data)

    return digest.hexdigest()


# --------------------------------------------------
# Peer discovery
# --------------------------------------------------

def announce_presence():
    while True:
        broadcast_message({
            "type": "DISCOVERY",
            "peer_id": PEER_ID,
            "hostname": HOSTNAME,
            "ip": LOCAL_IP
        }, DISCOVERY_PORT)

        time.sleep(BROADCAST_INTERVAL)


def listen_for_peers():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.bind(("", DISCOVERY_PORT))

    while True:
        try:
            data, address = sock.recvfrom(65507)
            message = json.loads(data.decode("utf-8"))

            if message.get("type") != "DISCOVERY":
                continue

            peer_id = message.get("peer_id")

            if not peer_id or peer_id == PEER_ID:
                continue

            with lock:
                peers[peer_id] = {
                    "hostname": message.get("hostname", "Unknown"),
                    "ip": address[0],
                    "last_seen": time.time()
                }

        except (OSError, ValueError):
            continue


def remove_inactive_peers():
    while True:
        time.sleep(5)
        now = time.time()

        with lock:
            inactive = [
                peer_id for peer_id, peer in peers.items()
                if now - peer["last_seen"] > PEER_TIMEOUT
            ]

            for peer_id in inactive:
                del peers[peer_id]
                remote_files.pop(peer_id, None)


# --------------------------------------------------
# Shared folder scanning
# --------------------------------------------------

def scan_shared_folder():
    files = []

    for current_folder, directories, filenames in os.walk(SHARED_FOLDER):

        directories[:] = [
            directory for directory in directories
            if not directory.startswith(".")
        ]

        for filename in filenames:
            if filename.startswith("."):
                continue

            full_path = os.path.join(current_folder, filename)

            try:
                relative_path = os.path.relpath(
                    full_path, SHARED_FOLDER
                ).replace("\\", "/")

                files.append({
                    "filename": filename,
                    "path": relative_path,
                    "size": os.path.getsize(full_path)
                })

            except OSError:
                continue

    return files


# --------------------------------------------------
# File advertising
# --------------------------------------------------

def advertise_files():
    while True:
        broadcast_message({
            "type": "FILE_LIST",
            "peer_id": PEER_ID,
            "hostname": HOSTNAME,
            "files": scan_shared_folder()
        }, FILE_PORT)

        time.sleep(FILE_AD_INTERVAL)


def listen_for_file_lists():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.bind(("", FILE_PORT))

    while True:
        try:
            data, address = sock.recvfrom(65507)
            message = json.loads(data.decode("utf-8"))

            if message.get("type") != "FILE_LIST":
                continue

            peer_id = message.get("peer_id")

            if not peer_id or peer_id == PEER_ID:
                continue

            files = message.get("files", [])

            if not isinstance(files, list):
                continue

            valid_files = []

            for info in files:
                if not isinstance(info, dict):
                    continue

                filename = info.get("filename")
                path = info.get("path")
                size = info.get("size")

                if not valid_relative_path(path, filename):
                    continue

                if not isinstance(size, int) or size < 0:
                    continue

                valid_files.append({
                    "filename": filename,
                    "path": path,
                    "size": size
                })

            with lock:
                remote_files[peer_id] = {
                    "hostname": message.get("hostname", "Unknown"),
                    "ip": address[0],
                    "files": valid_files
                }

        except (OSError, ValueError):
            continue


# --------------------------------------------------
# Search
# --------------------------------------------------

def perform_search():
    global current_search_id

    query = search_entry.get().strip()

    if not query:
        return

    current_search_id = str(uuid.uuid4())
    global search_signature
    search_signature = None
    search_results.clear()
    search_tree_data.clear()

    for item in search_tree.get_children():
        search_tree.delete(item)

    broadcast_message({
        "type": "SEARCH_REQUEST",
        "peer_id": PEER_ID,
        "search_id": current_search_id,
        "query": query
    }, SEARCH_PORT)

    status_label.config(text=f'Searching for "{query}"...')



def listen_for_search_messages():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.bind(("", SEARCH_PORT))

    while True:
        try:
            data, address = sock.recvfrom(65507)
            message = json.loads(data.decode("utf-8"))
            message_type = message.get("type")

            if message_type == "SEARCH_REQUEST":
                requester_id = message.get("peer_id")
                search_id = message.get("search_id")
                query = message.get("query", "")

                if requester_id == PEER_ID:
                    continue
                if not isinstance(query, str) or not search_id:
                    continue

                query_lower = query.casefold()
                shared_files = scan_shared_folder()
                results = []

                # File-name matches.
                for info in shared_files:
                    if query_lower in info["filename"].casefold():
                        results.append({
                            "kind": "file",
                            "filename": info["filename"],
                            "path": info["path"],
                            "size": info["size"]
                        })

                # Folder-name matches. Each folder is returned once, with
                # its total file count and aggregate size.
                folder_contents = {}
                for info in shared_files:
                    parts = info["path"].split("/")
                    for depth in range(1, len(parts)):
                        folder_path = "/".join(parts[:depth])
                        folder_name = parts[depth - 1]
                        entry = folder_contents.setdefault(
                            folder_path,
                            {"filename": folder_name, "size": 0, "file_count": 0}
                        )
                        entry["size"] += info["size"]
                        entry["file_count"] += 1

                for folder_path, folder_info in folder_contents.items():
                    if query_lower in folder_info["filename"].casefold():
                        results.append({
                            "kind": "folder",
                            "filename": folder_info["filename"],
                            "path": folder_path,
                            "size": folder_info["size"],
                            "file_count": folder_info["file_count"]
                        })

                response = {
                    "type": "SEARCH_RESPONSE",
                    "peer_id": PEER_ID,
                    "search_id": search_id,
                    "hostname": HOSTNAME,
                    "files": results
                }

                try:
                    reply = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                    reply.sendto(
                        json.dumps(response).encode("utf-8"),
                        (address[0], SEARCH_PORT)
                    )
                    reply.close()
                except OSError as error:
                    print("Search response error:", error)

            elif message_type == "SEARCH_RESPONSE":
                peer_id = message.get("peer_id")
                search_id = message.get("search_id")

                if peer_id == PEER_ID or search_id != current_search_id:
                    continue

                files = message.get("files", [])
                if not isinstance(files, list):
                    continue

                with lock:
                    known_peer = peers.get(peer_id)

                if not known_peer or known_peer["ip"] != address[0]:
                    continue

                for info in files:
                    if not isinstance(info, dict):
                        continue

                    kind = info.get("kind", "file")
                    filename = info.get("filename")
                    path = info.get("path")
                    size = info.get("size")

                    if kind not in ("file", "folder"):
                        continue
                    if not valid_relative_path(path, filename):
                        continue
                    if not isinstance(size, int) or size < 0:
                        continue

                    result_key = (peer_id, kind, path)
                    search_results[result_key] = {
                        "peer_id": peer_id,
                        "kind": kind,
                        "filename": filename,
                        "path": path,
                        "size": size,
                        "file_count": info.get("file_count", 0),
                        "hostname": message.get("hostname", "Unknown"),
                        "ip": address[0]
                    }

                root.after(0, refresh_search_results)

        except (OSError, ValueError, TypeError):
            continue



transfer_states = {}
search_signature = None

def refresh_search_results():
    global search_signature
    with lock:
        catalog = dict(remote_files)
    results = list(search_results.values())
    signature = repr((results, [(r['peer_id'], catalog.get(r['peer_id'], {}).get('files', [])) for r in results if r['kind'] == 'folder']))
    if signature == search_signature:
        return
    search_signature = signature
    selected = [search_tree_data.get(i) for i in search_tree.selection()]
    opened = { (v['peer_id'], v['path']): search_tree.item(i, 'open') for i,v in search_tree_data.items() if search_tree.exists(i) }
    search_tree.delete(*search_tree.get_children())
    search_tree_data.clear()
    nodes = {}
    def add(r, parent=''):
        key = (r['peer_id'], r['path'])
        if key in nodes:
            return nodes[key]
        folder = r['kind'] == 'folder'
        i = search_tree.insert(parent, 'end', text=r['filename'], values=(r['path'], 'Folder' if folder else f"{r['size']/1024:.1f} KB", r['hostname'], transfer_states.get((r['ip'],r['path']), '')), open=opened.get(key, True))
        nodes[key] = i
        search_tree_data[i] = r
        if r in selected: search_tree.selection_set(i)
        return i
    for r in sorted(results, key=lambda r: (r['kind'] != 'folder', r['path'].count('/'), r['path'])):
        parent = add(r)
        if r['kind'] != 'folder': continue
        prefix = r['path'] + '/'
        for f in sorted(catalog.get(r['peer_id'], {}).get('files', []), key=lambda f:f['path']):
            if not f['path'].startswith(prefix): continue
            current = parent
            parts = f['path'][len(prefix):].split('/')
            path = r['path']
            for part in parts[:-1]:
                path += '/' + part
                current = add(dict(r, path=path, filename=part, kind='folder'), current)
            add(dict(r, **f, kind='file'), current)


def transfer_state(ip, path, status, percent=0, detail=''):
    percent = max(0, min(100, percent))
    bar = '█' * int(percent/10) + '░' * (10-int(percent/10))
    value = f'{bar} {percent:.0f}% {status} {detail}'
    def update():
        transfer_states[(ip,path)] = value
        for i,r in search_tree_data.items():
            if r['ip']==ip and r['path']==path and search_tree.exists(i):
                search_tree.set(i,'progress',value)
        key = (ip,path)
        if key not in transfer_rows:
            transfer_rows[key] = transfer_tree.insert('', 'end', text=path, values=(value,))
        else:
            transfer_tree.set(transfer_rows[key], 'progress', value)
    root.after(0, update)


def wait_for_ack(sock, expected_type, transfer_id, expected_seq=None):
    sock.settimeout(ACK_TIMEOUT)

    while True:
        try:
            data, address = sock.recvfrom(65507)
            message = json.loads(data.decode("utf-8"))

            if message.get("transfer_id") != transfer_id:
                continue

            if message.get("type") != expected_type:
                continue

            if expected_seq is not None:
                if message.get("seq") != expected_seq:
                    continue

            return True

        except socket.timeout:
            return False

        except (OSError, ValueError):
            continue


def send_reliably(sock, packet, ack_type, transfer_id, seq=None):
    encoded = json.dumps(packet).encode("utf-8")

    for attempt in range(MAX_RETRIES):

        try:
            sock.send(encoded)
        except OSError:
            pass

        if wait_for_ack(sock, ack_type, transfer_id, seq):
            return True

    return False


# --------------------------------------------------
# UDP transfer: sender
# --------------------------------------------------

def serve_file_transfer(request_address, request):
    transfer_id = request.get("transfer_id")
    relative_path = request.get("path")

    transfer_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    try:
        transfer_sock.connect(request_address)

        filepath = safe_file_path(SHARED_FOLDER, relative_path)

        if not filepath or not os.path.isfile(filepath):
            transfer_sock.send(
                json.dumps({
                    "type": "TRANSFER_ERROR",
                    "transfer_id": transfer_id,
                    "message": "File not found."
                }).encode("utf-8")
            )
            return

        file_size = os.path.getsize(filepath)
        file_hash = sha256_file(filepath)

        total_chunks = (
            (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE
        )

        metadata = {
            "type": "TRANSFER_META",
            "transfer_id": transfer_id,
            "filename": os.path.basename(filepath),
            "path": relative_path,
            "size": file_size,
            "chunk_size": CHUNK_SIZE,
            "total_chunks": total_chunks,
            "sha256": file_hash
        }

        if not send_reliably(
            transfer_sock,
            metadata,
            "ACK_META",
            transfer_id
        ):
            print("Transfer metadata acknowledgment timed out.")
            return

        with open(filepath, "rb") as file:

            for sequence in range(total_chunks):

                chunk = file.read(CHUNK_SIZE)

                packet = {
                    "type": "FILE_CHUNK",
                    "transfer_id": transfer_id,
                    "seq": sequence,
                    "data": base64.b64encode(chunk).decode("ascii")
                }

                if not send_reliably(
                    transfer_sock,
                    packet,
                    "ACK_CHUNK",
                    transfer_id,
                    sequence
                ):
                    print("Chunk transfer failed:", sequence)
                    return

        end_packet = {
            "type": "TRANSFER_END",
            "transfer_id": transfer_id,
            "total_chunks": total_chunks
        }

        if send_reliably(
            transfer_sock,
            end_packet,
            "ACK_END",
            transfer_id
        ):
            print("Transfer completed:", relative_path)
        else:
            print("Final acknowledgment timed out.")

    except OSError as error:
        print("File transfer error:", error)

    finally:
        transfer_sock.close()

        with lock:
            active_transfers.discard(transfer_id)


def listen_for_transfer_requests():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("", TRANSFER_PORT))

    while True:
        try:
            data, address = sock.recvfrom(65507)
            request = json.loads(data.decode("utf-8"))

            if request.get("type") != "DOWNLOAD_REQUEST":
                continue

            requester_id = request.get("peer_id")
            transfer_id = request.get("transfer_id")
            relative_path = request.get("path")

            if not requester_id or not transfer_id:
                continue

            if not valid_relative_path(relative_path):
                continue

            with lock:
                known_peer = peers.get(requester_id)

                if not known_peer or known_peer["ip"] != address[0]:
                    continue

                if transfer_id in active_transfers:
                    continue

                active_transfers.add(transfer_id)

            threading.Thread(
                target=serve_file_transfer,
                args=(address, request),
                daemon=True
            ).start()

        except (OSError, ValueError):
            continue


# --------------------------------------------------
# UDP transfer: receiver
# --------------------------------------------------

def report_file_progress(callback, received, size, relative_path):
    if callback:
        callback(received, size, relative_path)


def download_file_original(result, progress_callback=None):
    """Download one file over UDP. Returns True only after integrity verification."""
    transfer_id = str(uuid.uuid4())

    peer_ip = result["ip"]
    relative_path = result["path"]

    destination = safe_file_path(DOWNLOAD_FOLDER, relative_path)
    if not destination:
        set_status("Invalid download path.")
        return False

    os.makedirs(os.path.dirname(destination), exist_ok=True)
    temporary_path = destination + ".part"

    request = {
        "type": "DOWNLOAD_REQUEST",
        "peer_id": PEER_ID,
        "transfer_id": transfer_id,
        "path": relative_path
    }

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(15)

    try:
        sock.sendto(
            json.dumps(request).encode("utf-8"),
            (peer_ip, TRANSFER_PORT)
        )

        set_status(f"Requesting {relative_path}...")
        metadata = None

        while metadata is None:
            data, address = sock.recvfrom(65507)
            message = json.loads(data.decode("utf-8"))

            if message.get("transfer_id") != transfer_id:
                continue

            if message.get("type") == "TRANSFER_ERROR":
                raise RuntimeError(message.get("message", "Transfer failed."))

            if message.get("type") == "TRANSFER_META":
                metadata = message

        expected_size = metadata.get("size")
        expected_hash = metadata.get("sha256")
        total_chunks = metadata.get("total_chunks")

        if not isinstance(expected_size, int) or expected_size < 0:
            raise RuntimeError("Invalid file size.")
        if not isinstance(total_chunks, int) or total_chunks < 0:
            raise RuntimeError("Invalid chunk count.")
        if not isinstance(expected_hash, str) or len(expected_hash) != 64:
            raise RuntimeError("Invalid SHA-256 value.")

        sock.sendto(
            json.dumps({
                "type": "ACK_META",
                "transfer_id": transfer_id
            }).encode("utf-8"),
            address
        )

        report_file_progress(progress_callback, 0, expected_size, relative_path)

        digest = hashlib.sha256()
        bytes_received = 0
        expected_sequence = 0
        consecutive_timeouts = 0

        sock.settimeout(3)

        with open(temporary_path, "wb") as output:
            while expected_sequence < total_chunks:
                try:
                    data, address = sock.recvfrom(65507)
                    packet = json.loads(data.decode("utf-8"))
                    consecutive_timeouts = 0
                except socket.timeout:
                    consecutive_timeouts += 1
                    if consecutive_timeouts > MAX_RETRIES + 2:
                        raise RuntimeError("Transfer timed out while receiving file data.")
                    continue

                if packet.get("transfer_id") != transfer_id:
                    continue
                if packet.get("type") == "TRANSFER_META":
                    sock.sendto(json.dumps({"type":"ACK_META","transfer_id":transfer_id}).encode(),address)
                    continue
                if packet.get("type") != "FILE_CHUNK":
                    continue

                sequence = packet.get("seq")
                if not isinstance(sequence, int):
                    continue

                if sequence < expected_sequence:
                    sock.sendto(
                        json.dumps({
                            "type": "ACK_CHUNK",
                            "transfer_id": transfer_id,
                            "seq": sequence
                        }).encode("utf-8"),
                        address
                    )
                    continue

                if sequence != expected_sequence:
                    continue

                chunk = base64.b64decode(
                    packet.get("data", ""),
                    validate=True
                )

                output.write(chunk)
                digest.update(chunk)
                bytes_received += len(chunk)

                sock.sendto(
                    json.dumps({
                        "type": "ACK_CHUNK",
                        "transfer_id": transfer_id,
                        "seq": sequence
                    }).encode("utf-8"),
                    address
                )

                expected_sequence += 1
                report_file_progress(
                    progress_callback, bytes_received, expected_size, relative_path
                )

            output.flush()
            os.fsync(output.fileno())

        # Wait for the sender's end packet. The sender retransmits it if its ACK
        # is lost, so this receiver remains available long enough to acknowledge it.
        end_timeouts = 0
        while True:
            try:
                data, address = sock.recvfrom(65507)
                packet = json.loads(data.decode("utf-8"))
            except socket.timeout:
                end_timeouts += 1
                if end_timeouts > MAX_RETRIES + 2:
                    raise RuntimeError("Timed out waiting for transfer completion.")
                continue

            if packet.get("transfer_id") != transfer_id:
                continue
            if packet.get("type") == "TRANSFER_END":
                break

        if bytes_received != expected_size:
            raise RuntimeError("File size verification failed.")
        if digest.hexdigest() != expected_hash:
            raise RuntimeError("SHA-256 verification failed.")

        os.replace(temporary_path, destination)

        sock.sendto(
            json.dumps({
                "type": "ACK_END",
                "transfer_id": transfer_id
            }).encode("utf-8"),
            address
        )

        report_file_progress(
            progress_callback, expected_size, expected_size, relative_path
        )
        set_status(f"Download complete: {relative_path}")
        print("Downloaded:", destination)
        print("SHA-256:", digest.hexdigest())
        return True

    except (OSError, ValueError, RuntimeError) as error:
        try:
            if os.path.exists(temporary_path):
                os.remove(temporary_path)
        except OSError:
            pass

        set_status(f"Download failed: {error}")
        print("Download error:", error)
        return False

    finally:
        sock.close()


def download_file(result, progress_callback=None):
    ip, path = result['ip'], result['path']
    started = time.monotonic()
    last = 0
    transfer_state(ip,path,'Downloading')
    def progress(received,size,name):
        nonlocal last
        now = time.monotonic()
        if now-last < .15 and received < size: return
        last = now
        speed = received / max(now-started,.001)
        eta = max(0,size-received)/max(speed,1)
        transfer_state(ip,path,'Downloading',min(99,100*received/max(size,1)),f'{speed/1024:.1f} KB/s | {eta:.0f}s')
        if progress_callback: progress_callback(received,size,name)
    try:
        success = download_file_original(result,progress)
    except Exception as error:
        set_status(str(error))
        success = False
    transfer_state(ip,path,'Complete' if success else 'Failed',100 if success else 0)
    return success


def update_progress_ui(current_file, file_number, total_files,
                       completed_bytes, current_file_bytes, total_bytes):
    overall_bytes = completed_bytes + current_file_bytes
    percent = 100 if total_bytes == 0 else min(
        100, (overall_bytes / total_bytes) * 100
    )

    def update():
        if progress_bar is not None:
            progress_bar["value"] = percent
        if progress_label is not None:
            progress_label.config(
                text=(
                    f"{percent:.1f}%  |  File {file_number} of {total_files}  |  "
                    f"{current_file}"
                )
            )

    if root:
        root.after(0, update)



def download_one_with_progress(result):
    """Worker for one selected search/tree file."""
    def progress(received, size, path):
        update_progress_ui(path, 1, 1, 0, received, max(size, 1))

    success = download_file(result, progress)
    if success:
        set_status(f"Download complete: {result['path']}")
        if root:
            root.after(0, lambda: progress_bar.configure(value=100))
    else:
        set_status(f"Download failed: {result['path']}")


def clear_other_tree_selection(event):
    """Keep only one active selection between the two file browsers."""
    if event.widget is peer_tree and peer_tree.selection():
        search_tree.selection_remove(search_tree.selection())
    elif event.widget is search_tree and search_tree.selection():
        peer_tree.selection_remove(peer_tree.selection())


def start_folder_download(peer_id, folder_path):
    with lock:
        peer_data = remote_files.get(peer_id)
        if not peer_data:
            messagebox.showerror(
                "Download Folder", "That peer is no longer available."
            )
            return
        peer_ip = peer_data["ip"]
        available_files = list(peer_data["files"])

    if folder_path:
        prefix = folder_path.rstrip("/") + "/"
        folder_files = [
            info for info in available_files
            if info["path"].startswith(prefix)
        ]
    else:
        folder_files = available_files

    if not folder_files:
        messagebox.showinfo(
            "Download Folder",
            "This folder contains no shared files."
        )
        return

    folder_files.sort(key=lambda item: item["path"].casefold())
    total_bytes = sum(max(0, item["size"]) for item in folder_files)

    confirmed = messagebox.askyesno(
        "Download Folder",
        f"Download {len(folder_files)} file(s) from "
        f"{folder_path or 'the peer shared folder'}?"
    )
    if not confirmed:
        return

    if not download_job_lock.acquire(blocking=False):
        messagebox.showinfo(
            "Download", "A download is already in progress. Please wait."
        )
        return

    for info in folder_files:
        transfer_state(peer_ip, info["path"], "Queued")

    threading.Thread(
        target=download_folder_worker,
        args=(peer_ip, folder_files, total_bytes),
        daemon=True
    ).start()


def download_selected_item():
    """Single button: download a selected file or an entire selected folder."""
    search_selection = search_tree.selection()
    peer_selection = peer_tree.selection()

    if search_selection:
        selected = search_tree_data.get(search_selection[0])
        if not selected:
            return

        if selected.get("kind", "file") == "folder":
            # Resolve the peer ID from the stored result key.
            peer_id = selected.get("peer_id")
            if not peer_id:
                set_status("Could not identify the folder's peer.")
                return
            start_folder_download(peer_id, selected["path"])
        else:
            if not download_job_lock.acquire(blocking=False):
                messagebox.showinfo(
                    "Download", "A download is already in progress. Please wait."
                )
                return

            def single_worker():
                try:
                    download_one_with_progress(selected)
                finally:
                    download_job_lock.release()

            threading.Thread(target=single_worker, daemon=True).start()
        return

    if peer_selection:
        selected = peer_tree_data.get(peer_selection[0])
        if not selected:
            return

        peer_id = selected["peer_id"]
        if selected["kind"] == "folder":
            start_folder_download(peer_id, selected["path"])
            return

        with lock:
            peer_data = remote_files.get(peer_id)
            if not peer_data:
                messagebox.showerror(
                    "Download", "That peer is no longer available."
                )
                return
            info = next(
                (item for item in peer_data["files"]
                 if item["path"] == selected["path"]),
                None
            )
            peer_ip = peer_data["ip"]

        if not info:
            messagebox.showerror(
                "Download", "That file is no longer being shared."
            )
            return

        result = {
            "ip": peer_ip,
            "path": info["path"],
            "filename": info["filename"],
            "size": info["size"]
        }

        if not download_job_lock.acquire(blocking=False):
            messagebox.showinfo(
                "Download", "A download is already in progress. Please wait."
            )
            return

        def single_worker():
            try:
                download_one_with_progress(result)
            finally:
                download_job_lock.release()

        threading.Thread(target=single_worker, daemon=True).start()
        return

    messagebox.showinfo(
        "Download",
        "Select a file or folder in either the shared-files tree or search results."
    )


def download_folder_worker(peer_ip, folder_files, total_bytes):
    completed_bytes = 0
    total_files = len(folder_files)
    successful_files = 0
    failed_files = []

    try:
        for index, info in enumerate(folder_files, start=1):
            result = {
                "ip": peer_ip,
                "path": info["path"],
                "filename": info["filename"],
                "size": info["size"]
            }
            current_size = max(0, info["size"])

            def progress(received, size, path, file_index=index):
                update_progress_ui(
                    path,
                    file_index,
                    total_files,
                    completed_bytes,
                    received,
                    max(total_bytes, 1)
                )

            update_progress_ui(
                info["path"], index, total_files,
                completed_bytes, 0, max(total_bytes, 1)
            )

            if download_file(result, progress):
                successful_files += 1
                completed_bytes += current_size
            else:
                failed_files.append(info["path"])

        final_percent = (
            100 if total_bytes == 0 and not failed_files
            else min(100, completed_bytes / max(total_bytes, 1) * 100)
        )

        if root:
            def finish():
                progress_bar["value"] = final_percent
                progress_label.config(
                    text=(
                        f"{final_percent:.1f}%  |  "
                        f"{successful_files}/{total_files} files downloaded"
                    )
                )
                status_label.config(
                    text=(
                        f"Folder download finished: {successful_files} of "
                        f"{total_files} files downloaded successfully."
                    )
                )
            root.after(0, finish)

        if failed_files:
            print("Files that failed to download:")
            for failed_path in failed_files:
                print(" -", failed_path)

    finally:
        download_job_lock.release()




# --------------------------------------------------
# GUI refresh
# --------------------------------------------------

peer_signature = None

def refresh_files():
    global peer_signature
    with lock:
        peer_snapshot = dict(peers)
        file_snapshot = dict(remote_files)
    signature = repr(sorted((pid, peer["hostname"], peer["ip"], sorted(file_snapshot.get(pid, {}).get("files", []), key=lambda f: f["path"])) for pid, peer in peer_snapshot.items()))
    if signature == peer_signature:
        refresh_search_results()
        root.after(2000, refresh_files)
        return
    peer_signature = signature
    opened = {(v["peer_id"], v["path"]): peer_tree.item(i, "open") for i, v in peer_tree_data.items() if peer_tree.exists(i)}
    scroll_position = peer_tree.yview()[0]
    previous_selection = peer_tree.selection()
    previous_data = (
        peer_tree_data.get(previous_selection[0])
        if previous_selection else None
    )

    for item in peer_tree.get_children():
        peer_tree.delete(item)

    peer_tree_data.clear()

    for peer_id, peer in peer_snapshot.items():
        peer_node = peer_tree.insert(
            "",
            "end",
            text=peer["hostname"],
            values=("", peer["ip"]),
            open=opened.get((peer_id, ""), True)
        )
        # Selecting a peer root downloads all files shared by that peer.
        peer_tree_data[peer_node] = {
            "kind": "folder",
            "peer_id": peer_id,
            "path": ""
        }

        peer_data = file_snapshot.get(peer_id)
        if not peer_data:
            continue

        folder_nodes = {}

        for info in peer_data["files"]:
            parts = info["path"].split("/")
            current_parent = peer_node
            current_path = ""

            for folder in parts[:-1]:
                current_path = (
                    current_path + "/" + folder
                    if current_path else folder
                )
                folder_key = (peer_id, current_path)

                if folder_key not in folder_nodes:
                    folder_nodes[folder_key] = peer_tree.insert(
                        current_parent,
                        "end",
                        text=folder,
                        values=("", ""),
                        open=opened.get(folder_key, True)
                    )
                    peer_tree_data[folder_nodes[folder_key]] = {
                        "kind": "folder",
                        "peer_id": peer_id,
                        "path": current_path
                    }

                current_parent = folder_nodes[folder_key]

            file_node = peer_tree.insert(
                current_parent,
                "end",
                text=parts[-1],
                values=(f'{info["size"] / 1024:.1f} KB', "")
            )
            peer_tree_data[file_node] = {
                "kind": "file",
                "peer_id": peer_id,
                "path": info["path"]
            }

    if previous_data and not search_tree.selection():
        for item_id, item_data in peer_tree_data.items():
            if item_data == previous_data:
                peer_tree.selection_set(item_id)
                break

    peer_tree.yview_moveto(scroll_position)
    refresh_search_results()
    root.after(2000, refresh_files)


# --------------------------------------------------
# GUI
# --------------------------------------------------

def create_interface():
    global root
    global peer_tree
    global search_tree
    global status_label
    global search_entry
    global progress_bar
    global progress_label, transfer_tree, transfer_rows

    root = tk.Tk()
    root.title("UDP Peer-to-Peer File Sharing - Version 8.1")
    root.geometry(f"{min(1100,root.winfo_screenwidth()-60)}x{min(850,root.winfo_screenheight()-100)}")
    root.minsize(480, 360)
    try: root.attributes("-zoomed", True)
    except tk.TclError: pass
    def fit_screen():
        if not root.attributes("-zoomed"):
            w,h=root.winfo_screenwidth(),root.winfo_screenheight()
            if root.winfo_width()>w or root.winfo_height()>h:
                root.geometry(f"{min(root.winfo_width(),w-30)}x{min(root.winfo_height(),h-70)}")
        root.after(1000,fit_screen)
    root.after(1000,fit_screen)

    ttk.Label(
        root,
        text="Peer-to-Peer File Sharing",
        font=("Arial", 16, "bold")
    ).pack(pady=10)

    ttk.Label(
        root,
        text=f"Your peer: {HOSTNAME} ({LOCAL_IP})"
    ).pack(pady=5)

    bottom = ttk.Frame(root)
    bottom.pack(side='bottom',fill='x',padx=8,pady=4)
    ttk.Button(bottom,text='Download Selected File / Folder',command=download_selected_item).pack()
    progress_label = ttk.Label(bottom,text='No active download.')
    progress_label.pack(fill='x')
    progress_bar = ttk.Progressbar(bottom,maximum=100)
    progress_bar.pack(fill='x')
    status_label = ttk.Label(bottom,text='Waiting for peers...')
    status_label.pack(fill='x')
    panes = ttk.Panedwindow(root,orient='vertical')
    panes.pack(fill='both',expand=True,padx=8,pady=4)
    def panel(title,weight):
        frame=ttk.Frame(panes)
        panes.add(frame,weight=weight)
        ttk.Label(frame,text=title,font=('Arial',11,'bold')).pack(anchor='w')
        return frame
    def tree(frame,columns,headings,widths):
        area=ttk.Frame(frame); area.pack(fill='both',expand=True)
        t=ttk.Treeview(area,columns=columns,show='tree headings',height=2,selectmode='browse')
        t.heading('#0',text='File / Folder'); t.column('#0',width=220,minwidth=80)
        for c,h,w in zip(columns,headings,widths):
            t.heading(c,text=h); t.column(c,width=w,minwidth=55)
        y=ttk.Scrollbar(area,orient='vertical',command=t.yview)
        x=ttk.Scrollbar(area,orient='horizontal',command=t.xview)
        t.configure(yscrollcommand=y.set,xscrollcommand=x.set)
        area.rowconfigure(0,weight=1); area.columnconfigure(0,weight=1)
        t.grid(row=0,column=0,sticky='nsew'); y.grid(row=0,column=1,sticky='ns'); x.grid(row=1,column=0,sticky='ew')
        return t
    peer_tree=tree(panel('Files Shared by Other Peers',2),('size','ip'),('Size','Peer IP'),(100,130))
    search_panel=panel('Search for Files and Folders',3)
    search_frame=ttk.Frame(search_panel); search_frame.pack(fill='x')
    search_entry=ttk.Entry(search_frame); search_entry.pack(side='left',fill='x',expand=True)
    search_entry.bind('<Return>',lambda event:perform_search())
    ttk.Button(search_frame,text='Search',command=perform_search).pack(side='left')
    search_tree=tree(search_panel,('path','size','peer','progress'),('Path','Size','Peer','Download Progress'),(180,80,100,320))
    transfer_tree=tree(panel('Transfers',2),('progress',),('Progress / Status',),(450,))
    transfer_rows={}
    peer_tree.bind('<<TreeviewSelect>>',clear_other_tree_selection)
    search_tree.bind('<<TreeviewSelect>>',clear_other_tree_selection)

    root.after(1000, refresh_files)
    root.mainloop()


# --------------------------------------------------
# Start application
# --------------------------------------------------

def start_background_threads():

    functions = [
        announce_presence,
        listen_for_peers,
        remove_inactive_peers,
        advertise_files,
        listen_for_file_lists,
        listen_for_search_messages,
        listen_for_transfer_requests
    ]

    for function in functions:
        threading.Thread(
            target=function,
            daemon=True
        ).start()


if __name__ == "__main__":
    start_background_threads()
    create_interface()
