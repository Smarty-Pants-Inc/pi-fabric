import fs from "node:fs";

import { statIdentitySync, numericIdentityMetadata as numericMetadata, type IdentityStats } from "./atomic-write.js";
export { statIdentitySync, type IdentityStats } from "./atomic-write.js";

// Keep the optional lstat/fstat adapter out of the startup graph. Byte counts,
// modes and elapsed times are numeric; dev/ino never pass through Number.
type Options = { throwIfNoEntry: false };
export function lstatIdentitySync(file: fs.PathLike, options: { bigint: true; throwIfNoEntry: false }): fs.BigIntStats | undefined;
export function lstatIdentitySync(file: fs.PathLike, options: { bigint: true }): fs.BigIntStats;
export function lstatIdentitySync(file: fs.PathLike): IdentityStats;
export function lstatIdentitySync(file: fs.PathLike, options: Options): IdentityStats | undefined;
export function lstatIdentitySync(file: fs.PathLike, options?: { bigint?: boolean; throwIfNoEntry?: boolean }): IdentityStats | fs.BigIntStats | undefined {
  const stat = options?.throwIfNoEntry === false ? fs.lstatSync(file, { bigint: true, throwIfNoEntry: false }) : fs.lstatSync(file, { bigint: true });
  return stat && (options?.bigint ? stat : numericMetadata(stat));
}
export function fstatIdentitySync(fd: number, options: { bigint: true }): fs.BigIntStats;
export function fstatIdentitySync(fd: number): IdentityStats;
export function fstatIdentitySync(fd: number, options?: { bigint: true }): IdentityStats | fs.BigIntStats {
  const stat = fs.fstatSync(fd, { bigint: true });
  return options?.bigint ? stat : numericMetadata(stat);
}

/** Ownership/type admission and exact identity from the SAME kernel observation. */
export const ownedIdentityStat = (file: string): IdentityStats | undefined => {
  try {
    const stat = lstatIdentitySync(file);
    if (stat.isSymbolicLink() || (stat.isFile() && stat.nlink !== 1) || (process.getuid && stat.uid !== process.getuid())) return;
    return stat;
  } catch { return; }
};

/** For modules whose entire synchronous stat surface is an identity boundary. */
export const identityFs = new Proxy(fs, { get(target, key) {
  if (key === "statSync") return statIdentitySync;
  if (key === "lstatSync") return lstatIdentitySync;
  if (key === "fstatSync") return fstatIdentitySync;
  return Reflect.get(target, key);
} }) as unknown as Omit<typeof fs, "statSync" | "lstatSync" | "fstatSync"> & {
  statSync: typeof statIdentitySync; lstatSync: typeof lstatIdentitySync; fstatSync: typeof fstatIdentitySync;
};

/** Legacy callers with safe IDs remain compatible; an already-rounded identity
 * cannot prove equality to any exact file. */
export const sameFileIdentity = (a: Pick<IdentityStats | fs.Stats, "dev" | "ino">, b: Pick<IdentityStats | fs.Stats, "dev" | "ino">): boolean => {
  const exact = (value: number | bigint): bigint | undefined => typeof value === "bigint" ? value : Number.isSafeInteger(value) ? BigInt(value) : undefined;
  const dev = exact(a.dev), ino = exact(a.ino);
  return dev !== undefined && ino !== undefined && dev === exact(b.dev) && ino === exact(b.ino);
};
