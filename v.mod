Module {
	name: 'syncdata'
	description: 'Explicit-lifetime local-first CRDTs, causal logical and hybrid clocks, canonical Merkle trees and incremental change journals, and Raft consensus replication with joint membership and deterministic cluster simulation for V'
	version: '0.1.0'
	license: 'MIT'
	author: 'Lukasz Radkiewicz'
	repo_url: 'https://github.com/radoxv/syncdata'
	repo_branch: 'main'
	dependencies: [
		'https://github.com/radoxv/base',
		'https://github.com/radoxv/memory',
		'https://github.com/radoxv/kernels',
		'https://github.com/radoxv/codec',
		'https://github.com/radoxv/collections',
		'https://github.com/radoxv/storage',
		'https://github.com/radoxv/state',
		'https://github.com/radoxv/inspect',
		'https://github.com/radoxv/security',
		'https://github.com/radoxv/simulation',
	]
}
