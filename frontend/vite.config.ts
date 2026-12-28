import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// The API has no authentication yet, so both servers stay on the loopback interface.
// Proxying keeps the browser on one origin, so the API needs no cross-origin access.
const api = process.env.API_URL ?? "http://127.0.0.1:8000";
const server = { host: "127.0.0.1", strictPort: true, proxy: { "/api": api, "/health": api } };

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: { ...server, port: 5173 },
  preview: { ...server, port: 4173 },
});
