// The @grpc/grpc-js side of the steering interop (scripts/interop/steer.sh):
// a stock grpc-js client that steers calls to the slot that owns them, with
// the channel options of skills/slot-routing/generic-clients.md, against
// grpc-compio's interop-steer-server.
//
//   node steer.js --server_host=localhost --server_port=10000 --slots=4
//       [--use_tls --ca_file=ca.pem]
//
// For each key 0..2*slots-1: a call on the ordinary client runs on the key's
// owner and carries compio-owner-slot naming it; the same call on a client
// steered to the owner (grpc.http_connect_target = dns:///slot-K:<port>) runs there
// with no hint, and its :authority is the server's real name, never slot-K.
// A client steered past the server's slots still works, through the hop,
// and its calls carry the hint (Node never sees X-Slot-Id).
//
// Prints OK and exits 0, or FAIL lines and exits 1.
'use strict';
const fs = require('fs');
const grpc = require('@grpc/grpc-js');

const flags = {};
for (const a of process.argv.slice(2)) {
  const [k, v] = a.replace(/^--/, '').split('=', 2);
  flags[k] = v === undefined ? 'true' : v;
}
const host = flags.server_host || 'localhost';
const port = Number(flags.server_port || 10000);
const slots = Number(flags.slots || 4);
const tls = flags.use_tls === 'true';
const credentials = tls
  ? grpc.credentials.createSsl(fs.readFileSync(flags.ca_file))
  : grpc.credentials.createInsecure();

// grpc.testing.TestService/EmptyCall with raw bytes: Empty is zero bytes.
const TestService = grpc.makeGenericClientConstructor({
  emptyCall: {
    path: '/grpc.testing.TestService/EmptyCall',
    requestStream: false,
    responseStream: false,
    requestSerialize: () => Buffer.alloc(0),
    requestDeserialize: (b) => b,
    responseSerialize: (b) => b,
    responseDeserialize: (b) => b,
  },
});

// From generic-clients.md, unchanged.
function steeredClient(Client, host, port, k, credentials) {
  return new Client(`${host}:${port}`, credentials, {
    'grpc.http_connect_target': `dns:///slot-${k}:${port}`, // undocumented: a URI
    'grpc.enable_http_proxy': 0,                     // ignore http_proxy / grpc_proxy
    'grpc.ssl_target_name_override': host,           // TLS checks the real name, not slot-K
    'grpc.client_idle_timeout_ms': 30000,
  });
}

function call(client, key) {
  return new Promise((resolve, reject) => {
    const md = new grpc.Metadata();
    md.set('x-route-key', String(key));
    const result = { hint: undefined };
    const learn = (m) => {
      const v = m.get('compio-owner-slot')[0];
      if (v !== undefined) result.hint = String(v);
    };
    const c = client.emptyCall(Buffer.alloc(0), md, { deadline: Date.now() + 10000 }, (err) => {
      if (err) reject(err);
    });
    c.on('metadata', (m) => {
      result.served = m.get('x-served-slot')[0];
      result.authority = m.get('x-authority')[0];
      learn(m);
    });
    c.on('status', (s) => {
      learn(s.metadata);
      if (s.code === grpc.status.OK) resolve(result);
    });
  });
}

async function main() {
  const fails = [];
  const fail = (m) => fails.push(m);
  const authority = `${host}:${port}`;
  const plain = new TestService(`${host}:${port}`, credentials, { 'grpc.enable_http_proxy': 0 });
  const owners = new Map();
  const steered = new Map();
  const all = [plain];
  for (let key = 0; key < 2 * slots; key++) {
    const owner = String(key % slots);
    try {
      let r = await call(plain, key);
      if (r.served !== owner) fail(`key ${key}: ordinary call ran on slot ${r.served}, want ${owner}`);
      if (r.hint !== owner) {
        fail(`key ${key}: ordinary call's hint ${r.hint}, want ${owner}`);
        continue;
      }
      owners.set(key, Number(r.hint));
      const k = owners.get(key);
      if (!steered.has(k)) {
        const c = steeredClient(TestService, host, port, k, credentials);
        steered.set(k, c);
        all.push(c);
      }
      r = await call(steered.get(k), key);
      if (r.served !== owner) fail(`key ${key}: steered call ran on slot ${r.served}, want ${owner}`);
      if (r.hint !== undefined) fail(`key ${key}: steered call carried hint ${r.hint} (steering didn't take)`);
      if (r.authority !== authority) fail(`key ${key}: steered call's :authority ${r.authority}, want ${authority}`);
    } catch (e) {
      fail(`key ${key}: ${e.message}`);
    }
  }
  const past = slots + 5;
  try {
    const c = steeredClient(TestService, host, port, past, credentials);
    all.push(c);
    const r = await call(c, 0);
    if (r.served !== '0') fail(`slot ${past}: call ran on slot ${r.served}, want 0`);
    if (r.hint !== '0') fail(`slot ${past}: hint ${r.hint}, want 0`);
  } catch (e) {
    fail(`slot ${past}: ${e.message}`);
  }
  for (const c of all) c.close();
  for (const f of fails) console.log(`FAIL ${f}`);
  if (fails.length) process.exit(1);
  console.log(`OK grpc-js steered ${2 * slots} keys over ${slots} slots (tls=${tls})`);
}

main().catch((e) => {
  console.log(`FAIL ${e.stack}`);
  process.exit(1);
});
