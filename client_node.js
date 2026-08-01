const path = require('path');
const fs = require('fs');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');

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

const CHUNK_SIZE = 64 * 1024;

function uploadFile(stub, filepath) {
  return new Promise((resolve, reject) => {
    const filename = path.basename(filepath);
    stub.RequestUpload({ filename }, (err, ack) => {
      if (err) return reject(err);
      if (!ack.accepted) {
        console.log('Server rejected upload:', filename);
        return resolve({ success: false, message: 'rejected' });
      }

      const call = stub.Upload((err, res) => {
        if (err) return reject(err);
        resolve(res);
      });

      const rs = fs.createReadStream(filepath, { highWaterMark: CHUNK_SIZE });
      rs.on('data', chunk => {
        call.write({ filename, data: chunk, final: false });
      });
      rs.on('end', () => {
        call.write({ filename, data: Buffer.alloc(0), final: true });
        call.end();
      });
      rs.on('error', err => {
        call.end();
        reject(err);
      });
    });
  });
}

async function producer(name, folder, target) {
  const package = media;
  const client = new package.MediaUpload(target, grpc.credentials.createInsecure());
  const files = fs.readdirSync(folder).filter(f => fs.statSync(path.join(folder, f)).isFile()).map(f => path.join(folder, f));
  for (const f of files) {
    console.log(name, 'uploading', f);
    try {
      const res = await uploadFile(client, f);
      console.log('Result', res);
    } catch (err) {
      console.error('Upload error', err);
    }
    await new Promise(r => setTimeout(r, 800 + Math.random() * 1600));
  }
}

// CLI
const argv = require('yargs')
  .option('producers', { alias: 'p', type: 'number', default: 2 })
  .option('base', { type: 'string', default: path.join(__dirname, 'producers') })
  .option('target', { type: 'string', default: 'localhost:50051' })
  .argv;

fs.mkdirSync(argv.base, { recursive: true });
for (let i = 1; i <= argv.producers; i++) {
  const folder = path.join(argv.base, `prod${i}`);
  fs.mkdirSync(folder, { recursive: true });
  // spawn producers
  producer(`P${i}`, folder, argv.target);
}
