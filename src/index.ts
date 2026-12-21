import { createFabricExtension } from "./extension.js";
export { FABRIC_MANAGED_HOST_VERSION } from "./extension.js";
export type { FabricManagedHostOptions } from "./managed-host.js";
export default createFabricExtension(import.meta.url);
