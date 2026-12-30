# Changelog

## [0.7.0](https://github.com/project-uatu/backend/compare/v0.6.0...v0.7.0) (2026-12-30)


### Features

* **api:** add gated authenticated deletion batches ([#130](https://github.com/project-uatu/backend/issues/130)) ([01e5a4a](https://github.com/project-uatu/backend/commit/01e5a4ad3c8c5475280295e23d90cc1bc85e4798))
* **privacy:** enable opt-in staged deletion with restore verification ([#131](https://github.com/project-uatu/backend/issues/131)) ([1650075](https://github.com/project-uatu/backend/commit/1650075324c40440577570c5ac902995d2fc2856))
* **store:** audit and replay staged deletion requests ([#128](https://github.com/project-uatu/backend/issues/128)) ([0b867ae](https://github.com/project-uatu/backend/commit/0b867ae3c3eed519e2889aca9104b52202948492))
* **store:** select bounded deletion batches under lock ([#126](https://github.com/project-uatu/backend/issues/126)) ([da2da26](https://github.com/project-uatu/backend/commit/da2da26294589a5a30df4b478b7d1fbc7c967169))

## [0.6.0](https://github.com/project-uatu/backend/compare/v0.5.0...v0.6.0) (2026-12-29)


### Features

* **api:** add private activity exports and audited downloads ([#102](https://github.com/project-uatu/backend/issues/102)) ([13117ad](https://github.com/project-uatu/backend/commit/13117ad24685a4c89d54ac93316d2a147cbf5107))
* **api:** manage retention policies and legal holds after takedown ([#101](https://github.com/project-uatu/backend/issues/101)) ([ef4f8b9](https://github.com/project-uatu/backend/commit/ef4f8b9e64ba4ecd63697730efe497dfd15fb347))
* **api:** redact profile names and revoke private exports ([#105](https://github.com/project-uatu/backend/issues/105)) ([dcca628](https://github.com/project-uatu/backend/commit/dcca628ef6be24644783e2d5d62de987572c8555))
* **privacy:** schedule and audit non-destructive deletion checks ([#106](https://github.com/project-uatu/backend/issues/106)) ([b8d8b9a](https://github.com/project-uatu/backend/commit/b8d8b9ae6b492db49d995a21430600a5b3725e59))
* **store:** fence logical restores until operator approval ([#114](https://github.com/project-uatu/backend/issues/114)) ([1416ead](https://github.com/project-uatu/backend/commit/1416ead3c92a32baa6d11ca77580d077ca23fffa))
* **store:** minimize shared commits during raw erasure drills ([#112](https://github.com/project-uatu/backend/issues/112)) ([e221f2e](https://github.com/project-uatu/backend/commit/e221f2e1bb652f9961e55169710a02e5832a599c))
* **store:** reconcile privacy decisions during offline restores ([#108](https://github.com/project-uatu/backend/issues/108)) ([68f1155](https://github.com/project-uatu/backend/commit/68f115527881f68eaa794c2e81cf8b831b4c85a7))
* **store:** reconcile verified identity moves during offline recovery ([#113](https://github.com/project-uatu/backend/issues/113)) ([58daa35](https://github.com/project-uatu/backend/commit/58daa35b3876a0ac6650fe4efa0f7acc464c63aa))
* **store:** record takedowns in a versioned privacy ledger ([#100](https://github.com/project-uatu/backend/issues/100)) ([8902f7d](https://github.com/project-uatu/backend/commit/8902f7d532deb6c307a497a51f23d765593fad6e))
* **store:** require authorized recovery fence enrollment ([#120](https://github.com/project-uatu/backend/issues/120)) ([6c48127](https://github.com/project-uatu/backend/commit/6c48127e10fa8529b0b8376c090202fcf56debd8))
* **store:** stage audit minimization and expiration ([#111](https://github.com/project-uatu/backend/issues/111)) ([83c1015](https://github.com/project-uatu/backend/commit/83c10151cc94f0241276922b0b070d53cbbe1f07))
* **store:** stage derived cleanup and guard normalization replay ([#109](https://github.com/project-uatu/backend/issues/109)) ([48da547](https://github.com/project-uatu/backend/commit/48da547320be6ff7ca1e473687c3895ffde7d429))
* **store:** stage raw erasure and suppress reingestion ([#110](https://github.com/project-uatu/backend/issues/110)) ([6035c6c](https://github.com/project-uatu/backend/commit/6035c6cbf41c85d1ea23908cfa9f1d28bfe811ed))
* **store:** track backup chain expiration and destruction receipts ([#107](https://github.com/project-uatu/backend/issues/107)) ([312b412](https://github.com/project-uatu/backend/commit/312b412f4458aa2eae0efe4aefa9cf41560fafa9))


### Bug Fixes

* **api:** hide retired merge sources from person reads ([#104](https://github.com/project-uatu/backend/issues/104)) ([0391fd0](https://github.com/project-uatu/backend/commit/0391fd0023c432f42ecc73f47e9e69fed4b22ba7))
* **privacy:** enforce takedowns across person reads and collection ([#97](https://github.com/project-uatu/backend/issues/97)) ([5673962](https://github.com/project-uatu/backend/commit/5673962ed324244a3a0f8aa0aee8e7b341aa6291))
* **store:** preserve legacy recovery reconciliation ([#122](https://github.com/project-uatu/backend/issues/122)) ([60b43d3](https://github.com/project-uatu/backend/commit/60b43d32f04fc6c18cfe97b63400d4640165876f))
* **store:** recheck erasure before approving a restored database ([#115](https://github.com/project-uatu/backend/issues/115)) ([90f39e1](https://github.com/project-uatu/backend/commit/90f39e1a0b21ac543e66572ddb51489971ac9e72))
* **store:** require matching recovery upgrade receipts ([#121](https://github.com/project-uatu/backend/issues/121)) ([baac55d](https://github.com/project-uatu/backend/commit/baac55d9e20e6c65cc2a8fca3dc88cd42d669341))
* **store:** verify deletion stage order during recovery ([#125](https://github.com/project-uatu/backend/issues/125)) ([a6bdf24](https://github.com/project-uatu/backend/commit/a6bdf24541e16fad73272c435b3da6aa537b2f1e))

## [0.5.0](https://github.com/project-uatu/backend/compare/v0.4.0...v0.5.0) (2026-12-28)


### Features

* accept identity claims with normalization generations ([#68](https://github.com/project-uatu/backend/issues/68)) ([d3b944d](https://github.com/project-uatu/backend/commit/d3b944d221872acf5a28c7e8c172ccde65078fed))
* add identity normalization generations ([#67](https://github.com/project-uatu/backend/issues/67)) ([36c73a1](https://github.com/project-uatu/backend/commit/36c73a1d628de11481b4aa49eebfe06229b7cc5e))
* add identity operation audit foundation ([#64](https://github.com/project-uatu/backend/issues/64)) ([f095f5e](https://github.com/project-uatu/backend/commit/f095f5e0f074951865464cbdc599c27428359708))
* add privacy takedown lifecycle ([#73](https://github.com/project-uatu/backend/issues/73)) ([a9c99a3](https://github.com/project-uatu/backend/commit/a9c99a3597bc21c0070e10ee109ac038b8ba2c0a))
* merge identities with conflict checks ([#71](https://github.com/project-uatu/backend/issues/71)) ([885fe14](https://github.com/project-uatu/backend/commit/885fe14d15eba484910777624b1ba62a1fbcb03b))
* rename identities with audited aliases ([#69](https://github.com/project-uatu/backend/issues/69)) ([712feeb](https://github.com/project-uatu/backend/commit/712feebbc8af6025cd05bcaf21db4d7df1f6ae1c))
* split identity assignments safely ([#70](https://github.com/project-uatu/backend/issues/70)) ([f2ff015](https://github.com/project-uatu/backend/commit/f2ff01510d79c4e792f8909009a868b45baae7d6))
* submit identity claims without reassignment ([#66](https://github.com/project-uatu/backend/issues/66)) ([e8fdfe6](https://github.com/project-uatu/backend/commit/e8fdfe671eff49870d6322e18b68358e8b293ea5))


### Bug Fixes

* **collector:** honor bounded page sizes across forges ([#89](https://github.com/project-uatu/backend/issues/89)) ([9018a75](https://github.com/project-uatu/backend/commit/9018a7580dd7a104185747d4dc456799f9812337))
* **forgejo:** keep history within the scan window ([#90](https://github.com/project-uatu/backend/issues/90)) ([c47faec](https://github.com/project-uatu/backend/commit/c47faeccd53b8f1d3a0c25eff29736e5ac94fefa))
* **github:** reject consecutive hyphens in logins ([#92](https://github.com/project-uatu/backend/issues/92)) ([3ecf659](https://github.com/project-uatu/backend/commit/3ecf65951f8463e2066653e058ee7294a3043f4e))
* **identity:** preserve normalization leases on assignment replay ([#93](https://github.com/project-uatu/backend/issues/93)) ([66addf6](https://github.com/project-uatu/backend/commit/66addf635414fd0a0a4fbc09ebad5b61c90e657c))
* **store:** bound database work by operation ([#94](https://github.com/project-uatu/backend/issues/94)) ([4d38cf4](https://github.com/project-uatu/backend/commit/4d38cf4741f78cbe05dd080ccae0aab454ac40b0))

## [0.4.0](https://github.com/project-uatu/backend/compare/v0.3.1...v0.4.0) (2026-12-25)


### Features

* expose collection progress in the job list ([#60](https://github.com/project-uatu/backend/issues/60)) ([72fddab](https://github.com/project-uatu/backend/commit/72fddab1e45f5416d78ab0f33552a32666e2c3c6))


### Bug Fixes

* allow incremental scans after boundary gaps ([#61](https://github.com/project-uatu/backend/issues/61)) ([5eae794](https://github.com/project-uatu/backend/commit/5eae794766911961c8c8aaa529fc39c1b68c8740))
* keep one failing repository from blocking a commit scan ([#53](https://github.com/project-uatu/backend/issues/53)) ([a30a0e4](https://github.com/project-uatu/backend/commit/a30a0e431dc5cc120496a7ee7d2c4c783bd02372))

## [0.3.1](https://github.com/project-uatu/backend/compare/v0.3.0...v0.3.1) (2026-12-25)


### Bug Fixes

* **deps:** update golang.org/x/text to v0.41.0 ([#43](https://github.com/project-uatu/backend/issues/43)) ([afb585b](https://github.com/project-uatu/backend/commit/afb585bae8c779d1b30cc438983a47f53731fdb0))
* **forgehttp:** keep forge tokens and request urls from leaking ([#44](https://github.com/project-uatu/backend/issues/44)) ([9508fb8](https://github.com/project-uatu/backend/commit/9508fb81030170980fdfc0a535a91105302c744e))
* **github:** stop release scans at the 10,000 release limit ([#50](https://github.com/project-uatu/backend/issues/50)) ([89d235a](https://github.com/project-uatu/backend/commit/89d235a9d93b6690fa8cd23341d1b074b6b34a91))
* **gitlab:** fail on approval event errors other than 403 and 404 ([#45](https://github.com/project-uatu/backend/issues/45)) ([e8d0de0](https://github.com/project-uatu/backend/commit/e8d0de0b5c818dbc379df657bd40a61f9d809b6a))
* remove repository names from coverage gap reasons ([#48](https://github.com/project-uatu/backend/issues/48)) ([827560d](https://github.com/project-uatu/backend/commit/827560dd1556af1f61993dc07f82b8366e1d1b11))
* remove repository names from the remaining gap reasons ([#51](https://github.com/project-uatu/backend/issues/51)) ([5138207](https://github.com/project-uatu/backend/commit/51382075841cc27537d99d4b398e6b631db8e518))

## [0.3.0](https://github.com/project-uatu/backend/compare/v0.2.0...v0.3.0) (2026-12-25)


### Features

* add organization project list ([13ec71f](https://github.com/project-uatu/backend/commit/13ec71ffe744bb9765f36020d2c91f3fa84cd722))
* add organization project list ([#41](https://github.com/project-uatu/backend/issues/41)) ([3eff918](https://github.com/project-uatu/backend/commit/3eff91886b6f30d72933cbdf83acfa95cf74457b))
* include source coverage and project counts in person list ([4dce4bc](https://github.com/project-uatu/backend/commit/4dce4bc8da6deb4c3818de190323157fe515623a))
* include source coverage and project counts in person list ([#40](https://github.com/project-uatu/backend/issues/40)) ([383269c](https://github.com/project-uatu/backend/commit/383269c9c43c614a9ee570b2fcac9c60f9f3a16c))


### Bug Fixes

* **api:** leave no persistent state for rejected requests ([8476fff](https://github.com/project-uatu/backend/commit/8476fffed1e57ed787e76fca30379033ca65fd22))
* **collector:** fail permanent normalization errors immediately ([04ac981](https://github.com/project-uatu/backend/commit/04ac981d2247e2ab5a0c0f68c892f8e263b83fab))
* **collector:** preserve joined errors from failed pages ([3efdd36](https://github.com/project-uatu/backend/commit/3efdd36c50fde60c887cd6eb323f9841e0fc188c))
* **github:** follow link headers for search pagination ([6539f21](https://github.com/project-uatu/backend/commit/6539f21f4df1ee9c16a4858da1758621bc869683))
* **github:** record a gap when a repository returns 404 ([6d1d2ce](https://github.com/project-uatu/backend/commit/6d1d2cef487a5c12292d56060181bf6aed23efbb))
* **github:** reject history cursors with invalid task dates ([78e9b41](https://github.com/project-uatu/backend/commit/78e9b414f66b114557b812cd66bba55aeb863833))
* reject malformed and cross-forge actor identities ([cb546a5](https://github.com/project-uatu/backend/commit/cb546a5e28862e56ce78a962cdadfff539fa6ac0))
* **server:** return 201 for person create once the commit succeeds ([563db50](https://github.com/project-uatu/backend/commit/563db50c5824590ea94df697a71a6c624b204886))
* **server:** send allow header with 405 responses ([1795df4](https://github.com/project-uatu/backend/commit/1795df48fb56b8bcb8959241d115f6e09f7c10b4))
* **server:** wait for active handlers before closing the database ([004fe9c](https://github.com/project-uatu/backend/commit/004fe9c1582e68c66af0d156fa610d437dcbca76))
* **store:** default collection job due time to the database clock ([05652be](https://github.com/project-uatu/backend/commit/05652be9f3696779bb6265e294b82566afc5326e))
* **store:** enforce the collection idempotency contract ([abf45f5](https://github.com/project-uatu/backend/commit/abf45f55d6c6e3a088c69e3a371c2f6d9c241858))
* **store:** quarantine legacy malformed actor rows at claim time ([d80af9c](https://github.com/project-uatu/backend/commit/d80af9c67d3bf65d978c306ec05a02099bc59c44))
* **store:** stop claiming collection jobs at the attempt limit ([dd768b7](https://github.com/project-uatu/backend/commit/dd768b70a6f538f0964915d52d503fba91e6c4dd))

## [0.2.0](https://github.com/project-uatu/backend/compare/v0.1.0...v0.2.0) (2026-10-22)


### Features

* collect bounded commit history across forges ([#35](https://github.com/project-uatu/backend/issues/35)) ([2ed8451](https://github.com/project-uatu/backend/commit/2ed84516f3696a0ca5eeca8721fcb14f25988578))
* collect gitlab.com and codeberg activity ([#30](https://github.com/project-uatu/backend/issues/30)) ([e6ba2b8](https://github.com/project-uatu/backend/commit/e6ba2b86e3a76e0e8c2a91c0df8459ecf6de1d3d))
* Kubernetes runtime contract and e2e harness ([70f5238](https://github.com/project-uatu/backend/commit/70f5238c4cf5e36050f8f13839afa57108af4482))

## 0.1.0 (2026-10-17)


### ⚠ BREAKING CHANGES

* GET /gh/users/{user}/contributions and GET / are removed, and GET no longer collects missing data. Run uatu collect before reading. Data is stored under a new source key, so previously collected data must be collected again.
* GET /devscores/{user} is removed and collect no longer fetches DevStats data.

### Features

* bootstrap snapshot collection and HTTP API ([4bd1368](https://github.com/project-uatu/backend/commit/4bd1368627d87d4ce6c229db7ff99db190f3542f))
* collect person-centric GitHub contribution history ([45dd2ef](https://github.com/project-uatu/backend/commit/45dd2eff14e696d16549a9ab4cbec2ca9dcfc4eb))
* collect person-centric GitHub contribution history ([#21](https://github.com/project-uatu/backend/issues/21)) ([1f1f0a6](https://github.com/project-uatu/backend/commit/1f1f0a6ff80598f846a69b88db4677aeba51fc62))
* **collector:** implement resumable collection worker ([ebf209e](https://github.com/project-uatu/backend/commit/ebf209e98d2d69007456f949f5bdd7bf3c4112ed))
* **collector:** implement resumable collection worker ([#19](https://github.com/project-uatu/backend/issues/19)) ([afd529c](https://github.com/project-uatu/backend/commit/afd529ce2785ee8ec43c4d8b4165b55298c208fe))
* make the scaffold API read-only ([2859f6f](https://github.com/project-uatu/backend/commit/2859f6f73eacafb6794c2d7075e761cf5ef7f96d)), closes [#2](https://github.com/project-uatu/backend/issues/2)
* remove the DevStats source ([255f636](https://github.com/project-uatu/backend/commit/255f636819f993e2b51fcceeda2e5a6f80ffe0cf)), closes [#2](https://github.com/project-uatu/backend/issues/2)
* **store:** migrate to PostgreSQL person, identity and event schema ([fb643ba](https://github.com/project-uatu/backend/commit/fb643ba9fb03d7e9f14d27ca702ccfe67b1efffe)), closes [#3](https://github.com/project-uatu/backend/issues/3)
* **store:** migrate to PostgreSQL person, identity and event schema ([#15](https://github.com/project-uatu/backend/issues/15)) ([41b88cd](https://github.com/project-uatu/backend/commit/41b88cde77ebd964fea9035de233319c689fda48))


### Bug Fixes

* address GitHub history collection review findings ([e458501](https://github.com/project-uatu/backend/commit/e458501c5132ecba02cef8d35768dc403e68904b))
* **collector:** address resumable collection review findings ([0ce2684](https://github.com/project-uatu/backend/commit/0ce2684a0f4f94bab55afa6bd02d04be6ee8deb2))
* **github:** give history constants explicit separate declarations ([8de19f3](https://github.com/project-uatu/backend/commit/8de19f3f580cd1a00a7aa38a704e1fb12b3dc63f))
* implement identity claim update for event people ([308b66d](https://github.com/project-uatu/backend/commit/308b66d20abb1d6e9828ad8276da78dc40c5da74))
* query to count identity keys using correct id ([60bcb72](https://github.com/project-uatu/backend/commit/60bcb728b45c5f06442bba40e167d70d04ffd958))
* serialize identity event-link updates ([d89c550](https://github.com/project-uatu/backend/commit/d89c550a672a8f5647772a87ccfb346563b7a712))
* **store:** normalize rate-limit reset precision ([c6fe9b9](https://github.com/project-uatu/backend/commit/c6fe9b9aad4564ce31c25e99a57e786d4ac364f9))
* update statement for normalized_events ([5db94ec](https://github.com/project-uatu/backend/commit/5db94ec1fb31dfe2e995b6939bfb7ffe4e1e8fff))
