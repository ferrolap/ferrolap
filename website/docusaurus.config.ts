import {themes as prismThemes} from 'prism-react-renderer';
import type {Config} from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';

const locale = process.env.DOCUSAURUS_CURRENT_LOCALE ?? 'zh-Hans';
const taglineByLocale: Record<string, string> = {
  'zh-Hans': 'MPP OLAP 数据库',
  en: 'MPP OLAP database',
};

const config: Config = {
  title: 'Ferrolap',
  tagline: taglineByLocale[locale] ?? taglineByLocale['zh-Hans'],
  // GitHub Pages：https://ferrolap.github.io/ferrolap/
  url: 'https://ferrolap.github.io',
  baseUrl: '/ferrolap/',
  organizationName: 'ferrolap',
  projectName: 'ferrolap',
  deploymentBranch: 'gh-pages',

  onBrokenLinks: 'throw',
  markdown: {
    hooks: {
      onBrokenMarkdownLinks: 'warn',
    },
  },

  i18n: {
    defaultLocale: 'zh-Hans',
    locales: ['zh-Hans', 'en'],
    localeConfigs: {
      'zh-Hans': {label: '简体中文', htmlLang: 'zh-Hans', direction: 'ltr'},
      en: {label: 'English', htmlLang: 'en', direction: 'ltr'},
    },
  },

  presets: [
    [
      'classic',
      {
        docs: {
          sidebarPath: './sidebars.ts',
          routeBasePath: '/',
        },
        blog: false,
        theme: {
          customCss: './src/css/custom.css',
        },
      } satisfies Preset.Options,
    ],
  ],

  themes: [
    [
      require.resolve('@easyops-cn/docusaurus-search-local'),
      {
        hashed: true,
        language: ['en', 'zh'],
        indexDocs: true,
        docsRouteBasePath: '/',
      },
    ],
  ],

  themeConfig: {
    navbar: {
      title: 'Ferrolap',
      items: [
        {
          type: 'docSidebar',
          sidebarId: 'docs',
          position: 'left',
          label: '文档',
        },
        {
          type: 'localeDropdown',
          position: 'right',
        },
      ],
    },
    footer: {
      style: 'dark',
      links: [
        {
          items: [
            {label: 'GitHub', href: 'https://github.com/ferrolap/ferrolap'},
            {label: 'NOTICE', href: 'pathname:///NOTICE'},
          ],
        },
      ],
      copyright: `Copyright © ${new Date().getFullYear()} Ferrolap contributors. Licensed under Apache-2.0.`,
    },
    prism: {
      theme: prismThemes.github,
      darkTheme: prismThemes.dracula,
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
