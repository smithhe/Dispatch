import { defineConfig, loadEnv } from "vite";
import react from "@vitejs/plugin-react";
import { resolveDevProxyTarget } from "./src/lib/proxyTarget";

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, "../..", ["DISPATCH_", "VITE_"]);
  const proxyTarget = resolveDevProxyTarget(env);

  return {
    envDir: "../..",
    plugins: [react()],
    clearScreen: false,
    server: {
      port: 5173,
      strictPort: true,
      proxy: {
        "/api": {
          target: proxyTarget,
          changeOrigin: true,
        },
        "/healthz": {
          target: proxyTarget,
          changeOrigin: true,
        },
      },
    },
  };
});
