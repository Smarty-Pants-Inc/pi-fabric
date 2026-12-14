// Preload for the stderr relay process: the first append meets the error Windows reports while a
// rename of the run directory is in flight (EBUSY), as a real OS failure of that call. Later calls are untouched.
const fs = require("node:fs");
const append = fs.appendFileSync;
let failed = false;
fs.appendFileSync = (...args) => {
  if (!failed) {
    failed = true;
    throw Object.assign(new Error("EBUSY: resource busy or locked, open"), { code: "EBUSY", syscall: "open" });
  }
  return append(...args);
};
