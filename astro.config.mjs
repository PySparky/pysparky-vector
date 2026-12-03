import { execFileSync } from 'node:child_process';

import starlight from '@astrojs/starlight';
import { defineConfig } from 'astro/config';
import starlightPydocs, { pydocsSidebarGroup } from 'starlight-pydocs';

const revision = process.env.GITHUB_SHA
	?? execFileSync('git', ['rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();

export default defineConfig({
	site: 'https://pysparky.github.io',
	base: '/pysparky-vector',
	trailingSlash: 'always',
	integrations: [
		starlight({
		title: 'PySpark Vector',
		description: 'Spark-native vector distance and similarity expressions.',
		social: [
			{
				icon: 'github',
				label: 'GitHub',
				href: 'https://github.com/PySparky/pysparky-vector',
			},
		],
		sidebar: [
			{ label: 'Home', link: '/' },
			{ label: 'Python API reference', link: '/api/' },
			{ label: 'Generated API pages', items: [pydocsSidebarGroup] },
			{
				label: 'About',
				items: [
					{ label: 'Licensing', link: '/about/licensing/' },
					{ label: 'Third-party notices', link: '/about/third-party-notices/' },
					{ label: 'Documentation maintenance', link: '/development/documentation/' },
				],
			},
		],
		plugins: [
			starlightPydocs({
				packages: [
					{
						name: 'pysparky_vector',
						label: 'pyspark-vector 0.1.0',
						search: ['.'],
						base: 'api/pysparky_vector',
						docstringStyle: 'google',
						sourceLink: {
							host: 'github',
							repo: 'PySparky/pysparky-vector',
							ref: revision,
							root: '.',
						},
					},
				],
				runner: {
					command: ['uvx', '--python', '3.11', '--from', 'griffe==2.4.1', 'griffe'],
				},
				inventories: ['python'],
				pythonInventory: false,
				publishInventory: true,
				symbolSearch: true,
				llmsTxt: true,
				pageMarkdown: true,
			}),
		],
		}),
	],
});
