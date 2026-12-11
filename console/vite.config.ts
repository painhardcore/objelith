import path from 'node:path'
import tailwindcss from '@tailwindcss/vite'
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

export default defineConfig({
  base: '/_console/',
  plugins: [react(), tailwindcss()],
  resolve: { alias: { '@': path.resolve(import.meta.dirname, 'src') } },
  build: { target: ['chrome123', 'firefox120', 'safari17.5'], cssTarget: ['chrome123', 'firefox120', 'safari17.5'], modulePreload: { polyfill: false }, license: { fileName: 'licenses.md' } },
  server: { proxy: { '^/(?!_console/|@|src/|node_modules/).*': { target: 'http://127.0.0.1:9000', changeOrigin: false, xfwd: false } } },
})
