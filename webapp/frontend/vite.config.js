import http from 'node:http'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const outputsDir = path.resolve(__dirname, '../../outputs')
const directLoopbackAgent = new http.Agent({ keepAlive: true })

function payguardOutputsAndLogPlugin() {
  return {
    name: 'payguard-outputs-static',
    configureServer(server) {
      server.middlewares.use((req, res, next) => {
        if (req.url && req.url.startsWith('/static/outputs/')) {
          const relName = decodeURIComponent(req.url.replace('/static/outputs/', '').split('?')[0])
          const safeName = path.basename(relName)
          const fullPath = path.join(outputsDir, safeName)
          if (fs.existsSync(fullPath) && fs.statSync(fullPath).isFile()) {
            const ext = path.extname(safeName).toLowerCase()
            const mime =
              ext === '.png'
                ? 'image/png'
                : ext === '.json'
                  ? 'application/json'
                  : ext === '.csv'
                    ? 'text/csv; charset=utf-8'
                    : 'application/octet-stream'
            res.statusCode = 200
            res.setHeader('Content-Type', mime)
            res.setHeader('Cache-Control', 'public, max-age=60')
            fs.createReadStream(fullPath).pipe(res)
            return
          }
        }
        next()
      })
    },
  }
}

export default defineConfig({
  plugins: [payguardOutputsAndLogPlugin(), react()],
  server: {
    host: true,
    port: 5173,
    strictPort: true,
    proxy: {
      '/api': {
        target: 'http://127.0.0.1:8000',
        changeOrigin: true,
        agent: directLoopbackAgent,
      },
      '/static': {
        target: 'http://127.0.0.1:8000',
        changeOrigin: true,
        agent: directLoopbackAgent,
      },
      '/ws': {
        target: 'ws://127.0.0.1:8000',
        ws: true,
        changeOrigin: true,
        agent: directLoopbackAgent,
      },
    },
  },
})
