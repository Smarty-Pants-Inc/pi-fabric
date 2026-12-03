import fs from "node:fs";
import { vi } from "vitest";

/** Model NTFS file IDs above Number.MAX_SAFE_INTEGER without changing any filesystem operation.
 * Distinct real files retain distinct bigint IDs, but Number stats lose their low bits.
 * Call from beforeEach; vi.restoreAllMocks restores the native stat functions.
 * Native Windows uses its real IDs: its verified native remover must see genuine IDs. */
export const wideFileIdentities = (): void => {
  if (process.platform === "win32") return;
  const ids = new Map<string, bigint>();
  const project = (stat: fs.Stats | fs.BigIntStats, exact: fs.BigIntStats, bigint = false) => {
    const key = `${exact.dev}:${exact.ino}`;
    let ino = ids.get(key);
    if (ino === undefined) { ino = (1n << 62n) + BigInt(ids.size + 1); ids.set(key, ino); }
    return new Proxy(stat, { get: (target, field) => field === "ino"
      ? bigint ? ino : Number(ino)
      : Reflect.get(target, field) });
  };
  for (const name of ["statSync", "lstatSync", "fstatSync"] as const) {
    const original = fs[name].bind(fs) as (...args: any[]) => fs.Stats | fs.BigIntStats | undefined;
    vi.spyOn(fs, name).mockImplementation(((file: unknown, options?: { bigint?: boolean }) => {
      const stat = original(file, options);
      if (!stat) return stat;
      const exact = original(file, { ...options, bigint: true })! as fs.BigIntStats;
      return project(stat, exact, options?.bigint);
    }) as typeof fs[typeof name]);
  }
  const stat = fs.promises.stat.bind(fs.promises);
  vi.spyOn(fs.promises, "stat").mockImplementation((async (file: fs.PathLike, options?: { bigint?: boolean }) =>
    project(await stat(file, options as { bigint: false }), await stat(file, { bigint: true }), options?.bigint)
  ) as typeof fs.promises.stat);
  const open = fs.promises.open.bind(fs.promises);
  vi.spyOn(fs.promises, "open").mockImplementation(async (...args) => {
    const handle = await open(...args);
    const stat = handle.stat.bind(handle);
    vi.spyOn(handle, "stat").mockImplementation((async (options?: { bigint?: boolean }) =>
      project(await stat(options as { bigint: false }), await stat({ bigint: true }), options?.bigint)
    ) as typeof handle.stat);
    return handle;
  });
};
