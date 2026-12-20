// CI-only Vite config for the admission-status browser proof. It serves the
// product's real index entry graph (src/main.ts -> src/lib/App.svelte ->
// real NativeQueueController) and substitutes ONLY the Tauri IPC seam with
// synthetic fixtures. Product vite.config.ts and all product source stay
// untouched; this config is never used by product builds.
import { fileURLToPath } from "node:url";
import { defineConfig } from "vite";
import { svelte } from "@sveltejs/vite-plugin-svelte";

const here = (path: string) => fileURLToPath(new URL(path, import.meta.url));
const alias = (find: RegExp, replacement: string) => ({ find, replacement });

export default defineConfig({
  root: here("../../"),
  plugins: [svelte()],
  clearScreen: false,
  resolve: {
    alias: [
      alias(/^@tauri-apps\/api\/core$/, here("./fixtures/tauri-core.ts")),
      alias(/^@tauri-apps\/api\/event$/, here("./fixtures/tauri-event.ts")),
      alias(/^@tauri-apps\/plugin-dialog$/, here("./fixtures/tauri-dialog.ts")),
    ],
  },
  server: {
    host: "127.0.0.1",
    port: 1421,
    strictPort: true,
  },
});
