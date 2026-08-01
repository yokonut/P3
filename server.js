const path = require('path');
const fs = require('fs');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const express = require('express');
const cors = require('cors');

const PROTO_PATH = path.join(__dirname, 'upload.proto');
const packageDef = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true
});
const grpcObj = grpc.loadPackageDefinition(packageDef);
const media = grpcObj.media;

const uploadsDirDefault = path.join(__dirname, 'uploads');

// Thread-safe ring buffer using SharedArrayBuffer and Atomics.
// Layout of the SharedArrayBuffer:
// 4 Int32 control words: [mutex(0), head(1), tail(2), count(3)] (16 bytes)
// followed by qsize slots of fixed byte size slotSize for UTF-8 encoded strings.

function createRingBuffer(qsize, slotSize) {
  const controlBytes = 4 * Int32Array.BYTES_PER_ELEMENT; // 16
  const sab = new SharedArrayBuffer(controlBytes + qsize * slotSize);
  const control = new Int32Array(sab, 0, 4);
  // control[0]=mutex, [1]=head, [2]=tail, [3]=count
  control[0] = 0; control[1] = 0; control[2] = 0; control[3] = 0;
  const dataBuf = new Uint8Array(sab, controlBytes);
  return { sab, control, dataBuf, controlBytes, slotSize, qsize };
}

function encodeStringToSlot(dataBuf, controlBytes, slotSize, index, str) {
  const encoder = new TextEncoder();
  const bytes = encoder.encode(str);
  const offset = index * slotSize;
  const slot = dataBuf.subarray(offset, offset + slotSize);
  slot.fill(0);
  slot.set(bytes.subarray(0, slotSize));
}

function decodeStringFromSlot(dataBuf, controlBytes, slotSize, index) {
  const offset = index * slotSize;
  const slot = dataBuf.subarray(offset, offset + slotSize);
  const zeropos = slot.indexOf(0);
  const slice = zeropos === -1 ? slot : slot.subarray(0, zeropos);
  const decoder = new TextDecoder();
  return decoder.decode(slice);
}

// spin-lock mutex using Atomics
function lock(control, mutexIndex = 0) {
  while (true) {
    const prev = Atomics.compareExchange(control, mutexIndex, 0, 1);
    if (prev === 0) return; // acquired
    Atomics.wait(control, mutexIndex, 1, 100); // wait 100ms
  }
}

function unlock(control, mutexIndex = 0) {
  Atomics.store(control, mutexIndex, 0);
  Atomics.notify(control, mutexIndex, 1);
}

function createServer(uploadDir, qsize, workers) {
  fs.mkdirSync(uploadDir, { recursive: true });

  const SLOT_SIZE = 1024; // bytes per slot for file path
  const ring = createRingBuffer(qsize, SLOT_SIZE);
  const { sab, control, dataBuf, slotSize } = ring;

  // start worker threads
  const { Worker } = require('worker_threads');
  for (let i = 0; i < workers; i++) {
    const w = new Worker(path.join(__dirname, 'worker.js'), {
      workerData: { sab, slotSize, qsize, uploadDir }
    });
    w.on('error', err => console.error('worker error', err));
    w.on('exit', (code) => console.log('worker exit', code));
  }

  // enqueue: write tempPath into slot; protected by mutex
  function enqueueToRing(tempPath) {
    const mutexIdx = 0, headIdx = 1, tailIdx = 2, countIdx = 3;
    // leaky bucket: check capacity without lock
    const cnt = Atomics.load(control, countIdx);
    if (cnt >= qsize) return false;
    lock(control, mutexIdx);
    try {
      // recompute tail and write
      const tail = Atomics.load(control, tailIdx);
      encodeStringToSlot(dataBuf, ring.controlBytes, slotSize, tail, tempPath);
      const newTail = (tail + 1) % qsize;
      Atomics.store(control, tailIdx, newTail);
      Atomics.add(control, countIdx, 1);
    } finally {
      unlock(control, mutexIdx);
    }
    // notify waiting consumers on countIdx
    Atomics.notify(control, 3, 1);
    return true;
  }

  const service = {
    RequestUpload: (call, callback) => {
      const cnt = Atomics.load(control, 3);
      if (cnt >= qsize) callback(null, { accepted: false });
      else callback(null, { accepted: true });
    },
    Upload: (call, callback) => {
      let filename = null;
      let writeStream = null;
      let tempPath = null;

      function cleanupAndReject(errMsg) {
        try { if (writeStream) writeStream.close(); } catch (e) {}
        if (tempPath) {
          fs.unlink(tempPath, () => {});
        }
        callback(null, { success: false, message: errMsg });
      }

      call.on('data', chunk => {
        try {
          if (!filename) {
            filename = chunk.filename || `upload_${Date.now()}`;
            const uniq = `${Date.now()}_${Math.random().toString(16).slice(2)}_${path.basename(filename)}.part`;
            tempPath = path.join(uploadDir, uniq);
            writeStream = fs.createWriteStream(tempPath, { flags: 'w' });
          }
          if (chunk.data && writeStream) {
            writeStream.write(chunk.data);
          }
        } catch (err) {
          console.error('stream write error', err);
          cleanupAndReject('stream write error');
        }
      });

      call.on('end', () => {
        if (!filename) {
          cleanupAndReject('no filename');
          return;
        }
        if (writeStream) {
          writeStream.end(() => {
            const ok = enqueueToRing(tempPath);
            if (!ok) {
              // drop: remove temp file
              fs.unlink(tempPath, () => {});
              callback(null, { success: false, message: 'queue full, dropped' });
            } else {
              callback(null, { success: true, message: 'enqueued' });
            }
          });
        } else {
          cleanupAndReject('no data written');
        }
      });

      call.on('error', err => {
        console.error('stream error', err);
        cleanupAndReject('stream error');
      });
    },
    ListUploads: (call, callback) => {
      fs.readdir(uploadDir, (err, files) => {
        if (err) return callback(err);
        const items = files.filter(f => fs.statSync(path.join(uploadDir, f)).isFile())
          .map(f => ({ filename: f, saved_path: path.join(uploadDir, f) }));
        callback(null, { items });
      });
    }
  };

  return service;
}

function startGrpc(bindAddr, uploadDir, qsize, workers) {
  const server = new grpc.Server();
  const svc = createServer(uploadDir, qsize, workers);
  server.addService(media.MediaUpload.service, svc);
  server.bindAsync(bindAddr, grpc.ServerCredentials.createInsecure(), (err, port) => {
    if (err) throw err;
    server.start();
    console.log('gRPC server listening on', bindAddr);
  });
}

function startHttp(guiPort, uploadDir) {
  const app = express();
  app.use(cors());
  app.use(express.static(path.join(__dirname, 'public')));
  app.use('/uploads', express.static(uploadDir));

  app.get('/api/list', async (req, res) => {
    try {
      const files = await fs.promises.readdir(uploadDir);
      const items = [];
      for (const f of files.reverse()) {
        const p = path.join(uploadDir, f);
        const s = await fs.promises.stat(p);
        if (s.isFile()) items.push({ filename: f, url: `/uploads/${encodeURIComponent(f)}` });
      }
      res.json(items);
    } catch (err) {
      res.json([]);
    }
  });

  app.listen(guiPort, () => console.log('HTTP GUI listening on', guiPort));
}

// CLI
const argv = require('yargs')
  .option('bind', { type: 'string', default: '[::]:50051' })
  .option('gui-port', { type: 'number', default: 5000 })
  .option('consumers', { alias: 'c', type: 'number', default: 4 })
  .option('queue', { alias: 'q', type: 'number', default: 10 })
  .option('uploads', { type: 'string', default: uploadsDirDefault })
  .argv;

startGrpc(argv.bind, argv.uploads, argv.queue, argv.consumers);
startHttp(argv['gui-port'], argv.uploads);
