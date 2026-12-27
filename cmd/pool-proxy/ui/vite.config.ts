import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  base: '/pool/ui/',
  plugins: [react()],
  build: {
    outDir: '../ui_dist',
    emptyOutDir: true,
  },
});
