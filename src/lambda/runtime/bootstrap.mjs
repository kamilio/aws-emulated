// Native Node adapter for the Lambda Runtime API. No npm dependencies.
import http from 'node:http';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { format } from 'node:util';
import { Writable } from 'node:stream';
import { finished } from 'node:stream/promises';

const streamingHandlers = new WeakSet();
const streamMetadata = new WeakMap();
globalThis.awslambda = {
  streamifyResponse(handler) {
    streamingHandlers.add(handler);
    return handler;
  },
  HttpResponseStream: {
    from(stream, metadata) {
      const prelude = Buffer.concat([Buffer.from(JSON.stringify(metadata)), Buffer.alloc(8)]);
      stream.setContentType('application/vnd.awslambda.http-integration-response');
      streamMetadata.set(stream, prelude);
      return stream;
    },
  },
};

process.on('SIGTERM', () => process.kill(-process.pid, 'SIGKILL'));
const origin = `http://${process.env.AWS_LAMBDA_RUNTIME_API}/2018-06-01/runtime/`;
let requestId;
if (process.env.AWS_LAMBDA_LOG_FORMAT === 'JSON') {
  const levels = {TRACE: 5, DEBUG: 10, INFO: 20, WARN: 30, ERROR: 40, FATAL: 50};
  const minimum = levels[process.env.AWS_LAMBDA_LOG_LEVEL ?? 'INFO'];
  for (const [method, level] of Object.entries({trace: 'TRACE', debug: 'DEBUG', log: 'INFO', info: 'INFO', warn: 'WARN', error: 'ERROR'})) {
    console[method] = (...args) => {
      if (levels[level] < minimum) return;
      const message = args.length === 1 && !(args[0] instanceof Error) ? args[0] : format(...args);
      let record;
      try { record = JSON.stringify({timestamp: new Date().toISOString(), level, requestId, message}); }
      catch { record = JSON.stringify({timestamp: new Date().toISOString(), level, requestId, message: format(...args)}); }
      process.stdout.write(record + '\n');
    };
  }
}

function request(method, suffix, body) {
  return new Promise((resolve, reject) => {
    const req = http.request(new URL(suffix, origin), {method, agent: false,
      headers: {'content-type': 'application/json'}}, res => {
      const chunks = [];
      res.on('data', chunk => chunks.push(chunk));
      res.on('error', reject);
      res.on('end', () => res.statusCode < 300
        ? resolve({body: Buffer.concat(chunks), headers: res.headers})
        : reject(new Error(`Runtime API returned ${res.statusCode}`)));
    });
    req.on('error', reject);
    req.end(body);
  });
}
function error(value, requestId) {
  const err = value instanceof Error ? value : new Error(String(value));
  console.error(err);
  return JSON.stringify({errorType: err.name, errorMessage: err.message,
    trace: String(err.stack ?? '').split('\n'), requestId});
}
async function streamResponse(handler, event, context, id) {
  let req;
  const response = new Promise((resolve, reject) => {
    req = http.request(new URL(`invocation/${id}/response`, origin), {
      method: 'POST', agent: false,
      headers: {
        'content-type': 'application/octet-stream',
        'lambda-runtime-function-response-mode': 'streaming',
        'transfer-encoding': 'chunked',
        trailer: 'Lambda-Runtime-Function-Error-Type, Lambda-Runtime-Function-Error-Body',
      },
    }, res => {
      res.resume();
      res.on('error', reject);
      res.on('end', () => res.statusCode < 300 ? resolve()
        : reject(new Error(`Runtime API returned ${res.statusCode}`)));
    });
    req.on('error', reject);
  });
  response.catch(() => {});
  function writePrelude() {
    const prelude = streamMetadata.get(stream);
    if (!prelude) return;
    streamMetadata.delete(stream);
    req.write(prelude);
  }
  const stream = new Writable({
    write(chunk, encoding, callback) {
      writePrelude();
      req.write(chunk, encoding, callback);
    },
    final(callback) { writePrelude(); callback(); },
  });
  stream.setContentType = value => req.setHeader('content-type', value);
  const complete = finished(stream);
  stream.finished = () => complete;
  complete.catch(() => {});
  req.on('error', err => stream.destroy(err));
  try {
    await handler(event, stream, context);
    if (!stream.writableEnded) stream.end();
    await complete;
  } catch (err) {
    stream.destroy();
    if (!req.headersSent) {
      req.destroy();
      throw err;
    }
    const body = error(err, id);
    req.addTrailers({
      'Lambda-Runtime-Function-Error-Type': err instanceof Error ? err.name : 'Error',
      'Lambda-Runtime-Function-Error-Body': Buffer.from(body).toString('base64'),
    });
  }
  req.end();
  await response;
}
let handler;
try {
  const spec = process.env._HANDLER;
  const split = spec.indexOf('.', spec.lastIndexOf('/') + 1);
  const module = path.resolve(process.env.LAMBDA_TASK_ROOT, spec.slice(0, split));
  const filename = [module, `${module}.js`, `${module}.mjs`, `${module}.cjs`].find(existsSync);
  if (!filename) throw new Error(`Cannot find handler module ${module}`);
  const exports = filename.endsWith('.cjs') ? createRequire(import.meta.url)(filename)
    : await import(pathToFileURL(filename));
  const lookup = obj => spec.slice(split + 1).split('.').reduce((value, key) => value?.[key], obj);
  handler = lookup(exports) ?? lookup(exports.default);
  if (typeof handler !== 'function') throw new TypeError('Handler is not callable');
} catch (err) {
  await request('POST', 'init/error', error(err));
  process.exit(1);
}
while (true) {
  const {body, headers} = await request('GET', 'invocation/next');
  const id = headers['lambda-runtime-aws-request-id'];
  requestId = id;
  let output, action;
  try {
    const result = await new Promise((resolve, reject) => {
      let completed = false;
      const callback = (err, value) => {
        if (completed) return;
        completed = true;
        if (err) {reject(err); return;}
        if (context.callbackWaitsForEmptyEventLoop) process.once('beforeExit', () => resolve(value));
        else resolve(value);
      };
      const context = {
        awsRequestId: id, invokedFunctionArn: headers['lambda-runtime-invoked-function-arn'],
        functionName: process.env.AWS_LAMBDA_FUNCTION_NAME,
        functionVersion: process.env.AWS_LAMBDA_FUNCTION_VERSION,
        memoryLimitInMB: process.env.AWS_LAMBDA_FUNCTION_MEMORY_SIZE,
        logGroupName: process.env.AWS_LAMBDA_LOG_GROUP_NAME,
        logStreamName: process.env.AWS_LAMBDA_LOG_STREAM_NAME,
        clientContext: headers['lambda-runtime-client-context']
          ? JSON.parse(headers['lambda-runtime-client-context']) : undefined,
        callbackWaitsForEmptyEventLoop: true,
        getRemainingTimeInMillis: () => Math.max(0, Number(headers['lambda-runtime-deadline-ms']) - Date.now()),
        done: callback, succeed: value => callback(null, value), fail: reject,
      };
      const result = streamingHandlers.has(handler)
        ? streamResponse(handler, JSON.parse(body), context, id)
        : handler(JSON.parse(body), context, callback);
      if (result && typeof result.then === 'function') result.then(resolve, reject);
    });
    if (streamingHandlers.has(handler)) continue;
    output = JSON.stringify(result === undefined ? null : result);
    action = 'response';
  } catch (err) {
    output = error(err, id);
    action = 'error';
  }
  await request('POST', `invocation/${id}/${action}`, output);
}
