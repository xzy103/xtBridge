import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

function externalLinksIntegration() {
	return {
		name: 'xtbridge-external-links',
		hooks: {
			'astro:config:setup': ({ config }) => {
				const hastPlugins = config.markdown?.processor?.options?.hastPlugins;
				if (!Array.isArray(hastPlugins)) return;
				hastPlugins.push({
					name: 'xtbridge-external-links',
					element: {
						filter: ['a'],
						visit(node, ctx) {
							const href = node.properties?.href;
							if (typeof href !== 'string' || !/^https?:\/\//i.test(href)) return;
							ctx.setProperty(node, 'target', '_blank');
							const rel = new Set(
								String(node.properties?.rel ?? '')
									.split(/\s+/)
									.filter(Boolean),
							);
							rel.add('noopener');
							rel.add('noreferrer');
							ctx.setProperty(node, 'rel', [...rel].join(' '));
						},
					},
				});
			},
		},
	};
}

export default defineConfig({
	site: 'https://xzy103.github.io',
	base: '/xtBridge',
	integrations: [
		externalLinksIntegration(),
		starlight({
			title: 'xtBridge',
			description: '让原 miniQMT 策略无缝桥接大 QMT，并在外部 IDE 直接开发与调试大 QMT 原生策略。',
			logo: {
				light: './src/assets/logo-light.svg',
				dark: './src/assets/logo-dark.svg',
				replacesTitle: false,
			},
			components: {
				SocialIcons: './src/components/SocialIcons.astro',
				EditLink: './src/components/EditLink.astro',
			},
			favicon: '/favicon.svg',
			head: [
				{
					tag: 'link',
					attrs: {
						rel: 'icon',
						type: 'image/svg+xml',
						href: '/xtBridge/favicon.svg',
					},
				},
			],
			customCss: ['./src/styles/custom.css'],
			defaultLocale: 'root',
			locales: {
				root: {
					label: '简体中文',
					lang: 'zh-CN',
				},
			},
			social: [
				{
					icon: 'github',
					label: 'GitHub',
					href: 'https://github.com/xzy103/xtBridge',
				},
			],
			editLink: {
				baseUrl: 'https://github.com/xzy103/xtBridge/edit/main/docs/',
			},
			sidebar: [
				{
					label: '开始使用',
					items: [
						{ label: '入门与概览', slug: 'getting-started/overview' },
						{ label: '快速开始', slug: 'getting-started/quick-start' },
						{ label: '内核配置与安全', slug: 'getting-started/kernel-config' },
					],
				},
				{
					label: '使用指南',
					items: [
						{ label: 'miniQMT 桥接模式', slug: 'guides/miniqmt-bridge' },
						{ label: '大 QMT Native 模式', slug: 'guides/qmt-native' },
						{ label: '离线仿真（dry-run）', slug: 'guides/dry-run' },
						{ label: '运维诊断与排障', slug: 'guides/diagnostics' },
					],
				},
				{
					label: '参考文档',
					items: [
						{ label: 'CLI 命令参考', slug: 'reference/cli' },
						{ label: 'HTTP / SSE 协议规范', slug: 'reference/protocol' },
					],
				},
				{
					label: '参与开发',
					items: [
						{ label: '本地开发与联调', slug: 'development/local-dev' },
						{ label: '扩展方向参考', slug: 'development/extensions' },
					],
				},
				{
					label: '存档',
					collapsed: true,
					items: [
						{ label: 'README（原版）', slug: 'archive/readme' },
						{ label: 'miniQMT 桥接模式（原版）', slug: 'archive/miniqmt-bridge' },
						{ label: 'Native 模式（原版）', slug: 'archive/qmt-native' },
						{ label: 'HTTP/SSE 协议规范（原版）', slug: 'archive/protocol' },
						{ label: '开发指南（原版）', slug: 'archive/development-guide' },
					],
				},
			],
		}),
	],
});
