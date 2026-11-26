/** @type {import('next').NextConfig} */
const nextConfig = {
  reactStrictMode: true,
  transpilePackages: ["lucide-react"],
  // Allow the frontend to call the API on a different origin during dev
  async rewrites() {
    return [];
  },
};

module.exports = nextConfig;
