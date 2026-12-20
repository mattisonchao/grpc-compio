// The official grpc-web JS client (grpc-web on npm, with xhr2 standing in
// for the browser's XMLHttpRequest) against grpc-compio-web's echo server
// (src/main.rs). Runs each case in text and binary mode and exits non-zero
// on the first failure.
//
//   node client.mjs http://127.0.0.1:8080

import assert from "node:assert/strict";
import xhr2 from "xhr2";
import grpcWeb from "grpc-web";

globalThis.XMLHttpRequest = xhr2;
const { GrpcWebClientBase, MethodDescriptor, MethodType, StatusCode } = grpcWeb;

const host = process.argv[2] ?? "http://127.0.0.1:8080";

// `message Num { int64 value = 1; }`, for small non-negative values.
class Num {
  constructor(value = 0) {
    this.value = value;
  }
}

function encode(num) {
  if (num.value === 0) return new Uint8Array();
  const bytes = [0x08];
  let v = num.value;
  while (v >= 0x80) {
    bytes.push((v & 0x7f) | 0x80);
    v = Math.floor(v / 128);
  }
  bytes.push(v);
  return new Uint8Array(bytes);
}

function decode(bytes) {
  if (bytes.length === 0) return new Num(0);
  assert.equal(bytes[0], 0x08, "field 1, varint");
  let value = 0;
  let scale = 1;
  for (let i = 1; i < bytes.length; i++) {
    value += (bytes[i] & 0x7f) * scale;
    scale *= 128;
    if ((bytes[i] & 0x80) === 0) break;
  }
  return new Num(value);
}

const method = (name, type) =>
  new MethodDescriptor(`/test.Echo/${name}`, type, Num, Num, encode, decode);
const echo = method("Echo", MethodType.UNARY);
const count = method("Count", MethodType.SERVER_STREAMING);
const fail = method("Fail", MethodType.UNARY);

function unary(client, descriptor, value) {
  return client.thenableCall(`${host}${descriptor.name}`, new Num(value), {}, descriptor);
}

function stream(client, value) {
  return new Promise((resolve, reject) => {
    const values = [];
    const call = client.serverStreaming(`${host}/test.Echo/Count`, new Num(value), {}, count);
    call.on("data", (num) => values.push(num.value));
    call.on("error", reject);
    call.on("end", () => resolve(values));
  });
}

for (const format of ["text", "binary"]) {
  const client = new GrpcWebClientBase({ format });
  const reply = await unary(client, echo, 300);
  assert.equal(reply.value, 300, `${format}: unary echo`);
  assert.deepEqual(await stream(client, 4), [0, 1, 2, 3], `${format}: server streaming`);
  await assert.rejects(unary(client, fail, 1), (error) => {
    assert.equal(error.code, StatusCode.NOT_FOUND, `${format}: status code`);
    assert.equal(error.message, "nope", `${format}: status message`);
    return true;
  });
  console.log(`grpc-web ${format}: unary, server streaming and errors pass`);
}
