// Process worker fixture that writes diagnostics to its real stderr, then behaves as fake-worker.mjs.
process.stderr.write("worker-stderr-fixture: startup diagnostic\n");
await import("./fake-worker.mjs");
