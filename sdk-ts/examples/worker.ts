// Runs the example workflows and activities against a Tenacity server:
//
//   node examples/worker.ts                      # $TENACITY_SERVER or http://127.0.0.1:7233
//   tenacity start -type GreetAll -input '["Ada","Bob"]' -wait
//
// It answers the same workflow types as the Go worker, so either can serve
// the "default" queue. Stop it with Ctrl-C.

import { Client, Worker } from "../src/index.ts";
import { register } from "./examples.ts";

const server = process.env.TENACITY_SERVER ?? "http://127.0.0.1:7233";
const worker = register(new Worker(new Client(server), { taskQueue: process.env.TENACITY_TASK_QUEUE ?? "default" }));
const stop = new AbortController();
process.once("SIGINT", () => stop.abort());
process.once("SIGTERM", () => stop.abort());
process.stderr.write(`tenacity TypeScript worker ${worker.workerId} polling ${server} (queue ${worker.taskQueue})\n`);
await worker.run(stop.signal);
