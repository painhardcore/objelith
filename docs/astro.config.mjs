import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

const version = process.env.DOCS_VERSION ?? 'next';

export default defineConfig({
  site: 'https://painhardcore.github.io',
  base: `/objelith/${version}`,
  integrations: [
    starlight({
      title: 'objelith',
      description: 'objelith is a fast, S3-compatible object storage server in one Rust binary.',
      logo: { src: './src/assets/logo.svg' },
      favicon: '/favicon.svg',
      social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/painhardcore/objelith' }],
      editLink: { baseUrl: 'https://github.com/painhardcore/objelith/edit/master/docs/' },
      customCss: [
        '@fontsource/barlow/400.css',
        '@fontsource/barlow/500.css',
        '@fontsource/barlow/600.css',
        '@fontsource/barlow-semi-condensed/500.css',
        '@fontsource/barlow-semi-condensed/600.css',
        '@fontsource/jetbrains-mono/400.css',
        './src/styles/theme.css',
      ],
      components: {
        SocialIcons: './src/components/SocialIcons.astro',
        Hero: './src/components/Hero.astro',
      },
      sidebar: [
        {
          label: 'Start here',
          items: ['start/introduction', 'start/quick-start', 'start/disk-failure', 'start/connect', 'start/install'],
        },
        {
          label: 'Store data',
          items: ['data/objects', 'data/versioning', 'data/object-lock', 'data/sharing', 'data/websites', 'data/select', 'data/quotas'],
        },
        {
          label: 'Manage data',
          items: [
            'manage/lifecycle',
            'manage/tiering',
            'manage/replication',
            'manage/site-replication',
            'manage/events',
            'manage/inventory',
            'manage/batch-jobs',
          ],
        },
        {
          label: 'Secure',
          items: [
            'security/iam',
            'security/bucket-access',
            'security/encryption',
            'security/tls',
            'guides/sso',
            'security/rate-limits',
            'security/sftp',
          ],
        },
        {
          label: 'Run',
          items: ['run/cluster', 'run/kubernetes', 'run/upgrade', 'run/healing', 'run/monitoring', 'run/logs', 'run/troubleshooting', 'run/console'],
        },
        { label: 'Guides', items: ['guides/migrate', 'guides/mc', 'guides/iceberg'] },
        {
          label: 'Reference',
          items: ['reference/configuration', 'reference/admin-cli', 'reference/storage-format', 'reference/benchmarks'],
        },
      ],
    }),
  ],
});
