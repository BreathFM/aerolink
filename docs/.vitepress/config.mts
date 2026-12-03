import { defineConfig } from 'vitepress'

export default defineConfig({
  title: 'aerolink',
  description: 'Lavalink v4 compatible audio node in Rust for Discord radio bots',
  lang: 'en-US',
  base: '/aerolink/',
  cleanUrls: true,
  lastUpdated: true,
  head: [
    ['link', { rel: 'icon', type: 'image/svg+xml', href: '/aerolink/logo.svg' }],
    ['meta', { name: 'theme-color', content: '#4ccdc9' }],
  ],
  themeConfig: {
    logo: '/logo.svg',
    nav: [
      { text: 'Guide', link: '/guide/getting-started', activeMatch: '/guide/' },
      { text: 'Reference', link: '/reference/rest-api', activeMatch: '/reference/' },
      { text: 'Contributing', link: '/contributing/', activeMatch: '/contributing/' },
      { text: 'Releases', link: 'https://github.com/BreathFM/aerolink/releases' },
    ],
    sidebar: {
      '/guide/': [
        {
          text: 'Introduction',
          items: [
            { text: 'Getting started', link: '/guide/getting-started' },
            { text: 'How it works', link: '/guide/how-it-works' },
          ],
        },
        {
          text: 'Using aerolink',
          items: [
            { text: 'Connect your bot', link: '/guide/connect' },
            { text: 'Run alongside Lavalink', link: '/guide/lavalink' },
            { text: 'Configuration', link: '/guide/configuration' },
            { text: 'Operations', link: '/guide/operations' },
          ],
        },
      ],
      '/reference/': [
        {
          text: 'Reference',
          items: [
            { text: 'REST API', link: '/reference/rest-api' },
            { text: 'Supported features', link: '/reference/supported' },
            { text: 'Docker images', link: '/reference/docker' },
          ],
        },
      ],
      '/contributing/': [
        {
          text: 'Contributing',
          items: [
            { text: 'Overview', link: '/contributing/' },
            { text: 'Releasing', link: '/contributing/releasing' },
          ],
        },
      ],
    },
    socialLinks: [{ icon: 'github', link: 'https://github.com/BreathFM/aerolink' }],
    editLink: {
      pattern: 'https://github.com/BreathFM/aerolink/edit/main/docs/:path',
      text: 'Edit this page on GitHub',
    },
    search: { provider: 'local' },
    footer: {
      message: 'Released under the MIT License.',
      copyright: 'Made for the BreathFM community · breathfm.de',
    },
  },
})
