import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

export default defineConfig({
	site: 'https://xzy103.github.io',
	base: '/xtBridge',
	integrations: [
		starlight({
			title: 'xtBridge',
			description: '让原 miniQMT 策略无缝桥接大 QMT，并在外部 IDE 直接开发与调试大 QMT 原生策略。',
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
						{ label: '简介与模式选型', slug: 'getting-started/overview' },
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
