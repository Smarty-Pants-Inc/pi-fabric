import { main } from "../../src/mesh-bridge.js";

process.env.PI_FABRIC_MESH_STATE_BACKEND = process.argv[2] === "agent" ? "file" : "sqlite";
process.exitCode = await main(process.argv.slice(2));
