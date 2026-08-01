const { parentPort, workerData } = require('worker_threads');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

// workerData: { sab, slotSize, qsize, uploadDir }
const sab = workerData.sab;
const slotSize = workerData.slotSize;
const qsize = workerData.qsize;
const uploadDir = workerData.uploadDir;

const control = new Int32Array(sab, 0, 4);
const controlBytes = 4 * Int32Array.BYTES_PER_ELEMENT;
const dataBuf = new Uint8Array(sab, controlBytes);

function decodeStringFromSlot(dataBuf, slotSize, index) {
  const offset = index * slotSize;
  const slot = dataBuf.subarray(offset, offset + slotSize);
  const zeropos = slot.indexOf(0);
  const slice = zeropos === -1 ? slot : slot.subarray(0, zeropos);
  const decoder = new TextDecoder();
  return decoder.decode(slice);
}

function lock(control, mutexIndex = 0) {
  while (true) {
    const prev = Atomics.compareExchange(control, mutexIndex, 0, 1);
    if (prev === 0) return;
    Atomics.wait(control, mutexIndex, 1, 100);
  }
}

function unlock(control, mutexIndex = 0) {
  Atomics.store(control, mutexIndex, 0);
  Atomics.notify(control, mutexIndex, 1);
}

async function processTask(tempPath) {
  try {
    // compute checksum for duplicate detection
    const hash = crypto.createHash('md5');
    const rs = fs.createReadStream(tempPath);
    for await (const chunk of rs) hash.update(chunk);
    const digest = hash.digest('hex');
    // check duplicates by scanning uploads dir for same checksum stored in .meta files
    // simple approach: store checksum in filename prefix
    const safe = `${Date.now()}_${path.basename(tempPath).replace(/\.part$/, '')}_${digest}.mp4`;
    const out = path.join(uploadDir, safe);
    // move
    await fs.promises.rename(tempPath, out);
    console.log('Worker moved', tempPath, '->', out);
  } catch (err) {
    console.error('processTask error', err);
    try { fs.unlink(tempPath, () => {}); } catch (e) {}
  }
}

async function consumerLoop() {
  const mutexIdx = 0, headIdx = 1, tailIdx = 2, countIdx = 3;
  while (true) {
    // wait for count > 0
    while (Atomics.load(control, countIdx) === 0) {
      Atomics.wait(control, countIdx, 0, 1000);
    }
    // acquire lock and pop head
    lock(control, mutexIdx);
    let head = Atomics.load(control, headIdx);
    const tempPath = decodeStringFromSlot(dataBuf, slotSize, head);
    const newHead = (head + 1) % qsize;
    Atomics.store(control, headIdx, newHead);
    Atomics.sub(control, countIdx, 1);
    unlock(control, mutexIdx);

    if (tempPath && tempPath.length > 0) {
      await processTask(tempPath);
    }
  }
}

consumerLoop().catch(err => console.error('consumerLoop error', err));
