source clients/conformance/typescript.sh
npm ci --prefix clients/react
npm run build --prefix clients/react
adapter=(node clients/react/test/frames.mjs)
