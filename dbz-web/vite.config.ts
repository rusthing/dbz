/// <reference types="vitest/config" />
import { defineConfig, loadEnv } from 'vite';
import react from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';
import { federation } from '@module-federation/vite';
import { fileURLToPath, URL } from 'node:url';
import { scopeUtilities } from './vite-plugin-scope-utilities.mjs';

function normalizeBase(raw?: string): string {
  const trimmed = (raw ?? '').trim();
  if (!trimmed || trimmed === '/') return '/';
  return `/${trimmed.replace(/^\/+|\/+$/g, '')}/`;
}

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '');
  const proxyTarget = env.VITE_PROXY_TARGET || 'http://127.0.0.1:9006';
  const admProxyTarget = env.VITE_ADM_PROXY_TARGET || 'http://127.0.0.1:9007';
  const base = normalizeBase(env.PUBLIC_BASE ?? env.VITE_PUBLIC_BASE);
  const sharedReact = { singleton: true, allowNodeModulesSuffixMatch: true } as const;

  return {
    base,
    plugins: [
      federation({
        name: 'dbz-web',
        filename: 'remoteEntry.js',
        exposes: { './dbz-app': './src/federation/DbzFederatedApp.tsx' },
        shared: {
          react: sharedReact,
          'react/jsx-runtime': sharedReact,
          'react-dom': sharedReact,
          'react-dom/client': sharedReact,
        },
        bundleAllCSS: true,
        manifest: true,
        dts: false,
        // 不生成 @mf-types 类型包：同一 workspace 内各端直接引用源码类型，运行时不消费该 zip；
        // 构建容器里没有 zip 命令，插件只会留下 0 字节 @mf-types.zip 并让 mf-manifest 指向它。
      }),
      react(),
      tailwindcss(),
      scopeUtilities('.dbz-federated'),
    ],
    resolve: {
      alias: { '@': fileURLToPath(new URL('./src', import.meta.url)) },
    },
    server: {
      port: 5174,
      origin: env.VITE_DEV_ORIGIN?.trim() || 'http://localhost:5174',
      proxy: {
        '/dbz': { target: proxyTarget, changeOrigin: true },
        '/admrs-svr': {
          target: admProxyTarget,
          changeOrigin: true,
          rewrite: (path) => path.replace(/^\/admrs-svr/, ''),
        },
      },
    },
    build: {
      outDir: 'dist',
      sourcemap: false,
      chunkSizeWarningLimit: 1100,
    },
    test: {
      environment: 'node',
      include: ['src/**/*.test.ts', 'src/**/*.test.tsx'],
    },
  };
});
