# Producer-Consumer gRPC Media Upload Demo

This demo implements a producer/consumer media upload simulation using gRPC for transport and a simple Flask-based GUI for the consumer.

Quick start (Node.js):

1. Install Node.js (v16+ recommended) and install dependencies:

```bash
npm install
```

2. Start the consumer (gRPC + Express GUI):

```bash
npm run start-server
# or: node server.js --bind [::]:50051 --gui-port 5000 -c 4 -q 10 --uploads uploads
```

3. Prepare producer folders and add some small mp4 files (or any video files):

```bash
mkdir producers\prod1 producers\prod2
# copy some sample .mp4 files into those folders
```

4. Start producers (from another machine or locally):

```bash
npm run start-client
# or: node client_node.js -p 2 --base producers --target your.server.host:50051
```

5. Open the GUI at http://localhost:5000/ to see uploaded videos. Hover to preview 10s, click to play.

Notes:
- This is a minimal demo; it does not transcode videos or generate thumbnails. The GUI previews the original video but stops after 10 seconds on hover.
- The server uses a leaky-bucket queue: `RequestUpload` will be rejected when queue capacity is reached and additional uploads will be dropped.
- Large file support: uploads are streamed and written directly to disk on the server as chunks are received, avoiding buffering entire files in memory. Increase `--consumers` and `--queue` to tune throughput for movie-sized files.

Concurrency and synchronization (course requirements)
-----------------------------------------------
- The server now demonstrates explicit threads and synchronization using Node.js `worker_threads` and `SharedArrayBuffer` + `Atomics`.
- A fixed-size ring buffer (bounded queue) is implemented in shared memory: it stores UTF-8 encoded temp file paths in fixed-size slots and uses control words for `mutex`, `head`, `tail`, and `count`.
- Producers (the gRPC `Upload` handler) stream incoming chunks to a temporary file and enqueue the temp file path into the shared ring buffer using an `Atomics`-based mutex (spin-lock) and `Atomics.notify` to wake waiting consumers.
- Consumers are actual worker threads (`-c` threads) that block-wait using `Atomics.wait` on the `count` control word, acquire the mutex, pop a task from the ring buffer, and then finalize the file (compute checksum and move to final uploads directory). This demonstrates threads, mutexes, and condition-variable style signaling.
- The leaky-bucket behavior is implemented: when the queue `count` reaches the maximum `-q` size, `RequestUpload` returns rejected and the server drops the uploaded temp file.

Duplicate detection (bonus)
--------------------------
- Each consumer computes an MD5 checksum of the uploaded file before moving it to the final location and appends the checksum to the filename. If you want a stricter duplicate-detection behavior (skip duplicates entirely), I can update the workers to maintain a shared checksum index with synchronization.

Running the threaded server
--------------------------
Install deps and run:

```bash
npm install
node server.js --bind [::]:50051 --gui-port 5000 -c 4 -q 10 --uploads uploads
```

5. Open the GUI at http://localhost:5000/ to see uploaded videos. Hover to preview 10s, click to play.

Notes:
- This is a minimal demo; it does not transcode videos or generate thumbnails. The GUI previews the original video but stops after 10 seconds on hover.
- The server uses a leaky-bucket queue: `RequestUpload` will be rejected when queue capacity is reached and additional uploads will be dropped.
