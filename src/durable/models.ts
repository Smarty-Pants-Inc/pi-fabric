import type { Models } from "@earendil-works/pi-ai";
import type { HarnessOptions } from "@earendil-works/pi-durable";

// Durable 1.1 uses the registry's getModel and request methods, not the raw
// providers. Keep requests on the owning registry: provider transcript brands
// are package-local and newer thinking maps also allow explicit undefined.
// Fabric validates the catalog synchronously; only the harness accepts a factory.
export type DurableModels = Models | Exclude<HarnessOptions["models"], () => unknown>;
export const harnessModels = (models: DurableModels): HarnessOptions["models"] =>
  models as HarnessOptions["models"];
