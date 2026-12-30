import { defineConfig } from "vite";

const intakePort = Number(process.env.AEGIS_INTAKE_PORT ?? 8873);
if (!Number.isInteger(intakePort) || intakePort < 1 || intakePort > 65535) {
  throw new Error("AEGIS_INTAKE_PORT must be a valid local port.");
}

const proxy = {
  "/api/intake": { target: `http://127.0.0.1:${intakePort}`, changeOrigin: true },
};

export default defineConfig({ server: { proxy }, preview: { proxy } });
