import { readFileSync } from 'node:fs'
import { defineConfig } from 'vite'

const notices = [
  'echarts/LICENSE', 'echarts/NOTICE', 'echarts/licenses/LICENSE-d3',
  'zrender/LICENSE', 'react/LICENSE', 'react-dom/LICENSE', 'scheduler/LICENSE',
  'lucide-react/LICENSE', 'tslib/LICENSE.txt', 'tslib/CopyrightNotice.txt',
]

const base = '/admin/'
let themeScript = 'src/initial-theme.js'

export default defineConfig({
  base,
  plugins: [{
    // The console CSP requires external scripts, and /admin/assets/ is cached immutably.
    name: 'initial-theme',
    enforce: 'pre',
    generateBundle() {
      const source = readFileSync(new URL('./src/initial-theme.js', import.meta.url))
      themeScript = this.getFileName(this.emitFile({ type: 'asset', name: 'initial-theme.js', source }))
    },
    transformIndexHtml() {
      return [{ tag: 'script', attrs: { src: base + themeScript }, injectTo: 'head' }]
    },
  }, {
    name: 'dependency-notices',
    generateBundle() {
      const source = notices.map(file =>
        `${file}\n\n${readFileSync(new URL(`./node_modules/${file}`, import.meta.url), 'utf8')}`).join('\n\n')
      this.emitFile({ type: 'asset', fileName: 'assets/third-party-notices.txt', source })
    },
  }],
  build: {
    rolldownOptions: {
      output: {
        codeSplitting: {
          groups: [{ name: 'chart-canvas', test: /[\\/]node_modules[\\/]zrender[\\/]/ }],
        },
      },
    },
  },
})
