import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

const site = (process.env.SITE_URL || 'https://justusepostgres.github.io').replace(/\/+$/, '');
const rawBase = process.env.BASE_PATH ?? '/pg_flaro';
const base = rawBase === '' || rawBase === '/' ? '/' : rawBase;
const basePrefix = base === '/' ? '' : base.replace(/\/+$/, '');
const ogImageUrl = `${site}${basePrefix}/brand/pg-flaro-social-preview.png`;

export default defineConfig({
  site,
  base,
  integrations: [
    starlight({
      title: 'pg_flaro',
      description:
        "What if Redis lived inside PostgreSQL? An in-memory RESP2/RESP3 cache backed by WAL-logged tables—so you don't need another cache database.",
      favicon: '/brand/pg-flaro-avatar.svg',
      logo: {
        light: './src/assets/pg-flaro-logo.svg',
        dark: './src/assets/pg-flaro-logo-dark.svg',
        replacesTitle: true,
      },
      social: [
        {
          icon: 'github',
          label: 'GitHub',
          href: 'https://github.com/justusepostgres/pg_flaro',
        },
      ],
      customCss: ['./src/styles/starlight.css'],
      head: [
        {
          tag: 'meta',
          attrs: {
            property: 'og:image',
            content: ogImageUrl,
          },
        },
        {
          tag: 'meta',
          attrs: {
            name: 'twitter:card',
            content: 'summary_large_image',
          },
        },
        {
          tag: 'meta',
          attrs: {
            name: 'twitter:image',
            content: ogImageUrl,
          },
        },
        {
          tag: 'link',
          attrs: {
            rel: 'preconnect',
            href: 'https://fonts.googleapis.com',
          },
        },
        {
          tag: 'link',
          attrs: {
            rel: 'preconnect',
            href: 'https://fonts.gstatic.com',
            crossorigin: true,
          },
        },
        {
          tag: 'link',
          attrs: {
            rel: 'stylesheet',
            href: 'https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500;600&display=swap',
          },
        },
      ],
      sidebar: [
        {
          label: 'Getting Started',
          items: [
            { label: 'Overview', slug: 'docs/overview' },
            { label: 'Quick Start', slug: 'docs/quick-start' },
            { label: 'Installation', slug: 'docs/installation' },
          ],
        },
        {
          label: 'Guides',
          items: [
            { label: 'Architecture & Persistence', slug: 'docs/architecture' },
            { label: 'Configuration & Tuning', slug: 'docs/configuration' },
            { label: 'Redis Cluster Mode', slug: 'docs/redis-cluster' },
            { label: 'Linux ARM64 Benchmarks', slug: 'docs/benchmarks' },
          ],
        },
        {
          label: 'Reference',
          items: [
            { label: 'Command Compatibility', slug: 'docs/commands' },
            { label: 'Scripting & Security', slug: 'docs/scripting-and-security' },
            { label: 'Operations & Development', slug: 'docs/operations' },
          ],
        },
      ],
    }),
  ],
});
