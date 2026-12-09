# Changelog

## v0.16.0 (2026-12-09)

 * [2a58477](https://github.com/numaproj/numaflow-python/commit/2a584774138790a91a5da386d620e3ddd3c412c7) pynumaflow-lite: Pythonic APIs for Session Reducer (#404)
 * [642e956](https://github.com/numaproj/numaflow-python/commit/642e956039eec26a80fb8109ba79342ec8447682) fix: raise grpcio/protobuf floors and regenerate gencode with grpcio-tools 1.81.2 (#403)
 * [ee4d9e5](https://github.com/numaproj/numaflow-python/commit/ee4d9e587296d7219b6ff2be7f62e12c3f7e1d95) ci(fix): speed up CI by bumping grpcio to releases with cp314/cp315 wheels (#402)
 * [52770f6](https://github.com/numaproj/numaflow-python/commit/52770f687c5b7f98483da1ecf09b9b4d557e6dd0) fix(pynumaflow): allow protobuf 7.x and fix stale grpcio pins (#391)
 * [df35fd7](https://github.com/numaproj/numaflow-python/commit/df35fd77bf56ebf82e6bbcd98cca023bd229d56a) fix: don't shut down streaming servicers when the client closes the stream (#401)
 * [acc4a76](https://github.com/numaproj/numaflow-python/commit/acc4a76bde6d1bd3d1fc69fc6d0be319e1fa8a7a) fix: don't shut down the reducer when the client closes the stream (#399)
 * [53a30c4](https://github.com/numaproj/numaflow-python/commit/53a30c48b13f84f9b1eeea8855d8f5198bade0af) feat: support metadata for batch/stream map (#397)
 * [f4c3537](https://github.com/numaproj/numaflow-python/commit/f4c3537a07753f29a1ce61c5d9fedffa0cc85729) pynumaflow-lite: Pythonic APIs for Sourcer (#396)
 * [274e3ea](https://github.com/numaproj/numaflow-python/commit/274e3ea2e42d53bdc006e71a79559a516190b55b) feat: allow creating drop message for accumulator (#385)

### Contributors

 * Abdullah Yildirim
 * Adarsh Jain
 * Griff
 * Isaiah Harville
 * Sreekanth
 * Vigith Maurice

## v0.15.0 (2026-11-18)

 * [1f585fb](https://github.com/numaproj/numaflow-python/commit/1f585fb1d45e9a95d50bf502c6b4749b8dce522f) fix(examples): build asyncio_reduce image from the pynumaflow root (#392)
 * [58cb476](https://github.com/numaproj/numaflow-python/commit/58cb4764b6fbeba87417cc134b42836d4e108fd5) fix: update asyncio_reduce example to the current reducer API
 * [245b105](https://github.com/numaproj/numaflow-python/commit/245b1059d47c9cd5be99130c5a67e22c5ba3da83) pynumaflow-lite: Pythonic APIs for Reducer and ReduceStreamer (#389)
 * [acbb681](https://github.com/numaproj/numaflow-python/commit/acbb68135076f9122182a0ba3717da7b4d07ad3f) chore(pynumaflow): drop Python 3.10 and add Python 3.15 support (#388)
 * [fb9c066](https://github.com/numaproj/numaflow-python/commit/fb9c066acf645c280e411e73da4d4187da8ee991) pynumaflow-lite: Drop Python 3.10 and add Python 3.15 to the supported versions. (#387)
 * [295aaaf](https://github.com/numaproj/numaflow-python/commit/295aaaf51b923dc368d0883d16bed3bdbd6418b0) pynumaflow-lite: Pythonic APIs for Sourcetransformer (#386)
 * [2d585e6](https://github.com/numaproj/numaflow-python/commit/2d585e62584ac36f0e573f94d5b27cad662ffe69) pynumaflow-lite: Use exception group to report all errors in Sinker (#384)
 * [20b7f71](https://github.com/numaproj/numaflow-python/commit/20b7f7195444b6c60016b16ca0519a3e638b2f88) pynumaflow-lite: Pythonic APIs for mapstreamer (#383)
 * [3403754](https://github.com/numaproj/numaflow-python/commit/34037547e4bf351245c40a91747a6669d90c4f3a) refactor(pynumaflow-lite): Pythonic APIs for BatchMapper (#382)
 * [5e64760](https://github.com/numaproj/numaflow-python/commit/5e6476085d8fb5e8b689dccca21c51d38713b9fc) feat: allow creating drop message for accumulator (#358)
 * [5fd1823](https://github.com/numaproj/numaflow-python/commit/5fd182367ebde6b25600cacc92050722690acced) feat(pynumaflow-lite): nack option for source/trf/map/sink (#377)
 * [b4231f3](https://github.com/numaproj/numaflow-python/commit/b4231f3f79707eae683ab1799ca52eacead9422a) feat(example): concurrent processing using BatchMapper with BatchMapAsyncServer (#372)
 * [dc5092d](https://github.com/numaproj/numaflow-python/commit/dc5092d342a7840d527ced2cf7d085cc16dbec83) pynumaflow-lite: Make mapper APIs more Pythonic. (#374)
 * [82cd56f](https://github.com/numaproj/numaflow-python/commit/82cd56f7b153b458eda4314c90ea56063bc972ed) chore(revert): Pythonic APIs for unary/batchmap/mapstream (#373)
 * [0bccb8d](https://github.com/numaproj/numaflow-python/commit/0bccb8dabe94c06305e204ab4ea62888d43b5720) chore(pynumaflow-lite): Pythonic APIs for unary/batchmap/mapstream (#368)
 * [1079b70](https://github.com/numaproj/numaflow-python/commit/1079b70f3b73575ce9729b2a03957a824ae68cbc) feat: introduce API to fail a message in udf/transformer (#370)
 * [e96694e](https://github.com/numaproj/numaflow-python/commit/e96694e1f1d2ecc0cc3a171ea60ee7d28937ac9b) feat: end to end wiring for per message nack (#365)
 * [86c27d4](https://github.com/numaproj/numaflow-python/commit/86c27d4914fbe52d4ae01e60c311b8113f06bca2) pynumaflow-lite: Upgrade dependencies, setup CI (#362)

### Contributors

 * Abdullah Yildirim
 * Aditya Soni
 * Atishay Kasliwal
 * Isaiah Harville
 * Sreekanth
 * Vaibhav Kant Tiwari
 * Vigith Maurice

## v0.14.0 (2026-07-04)

 * [030ded1](https://github.com/numaproj/numaflow-python/commit/030ded11faf86b8226a7ae5526567edf4c103a00) fix: use the closed window in the eof response (#360)

### Contributors

 * Vaibhav Kant Tiwari

## v0.13.0 (2026-04-16)

 * [e3d3afd](https://github.com/numaproj/numaflow-python/commit/e3d3afde3ca14df936771b5a72f87f9072742a8d) Release 0.13.0 (#355)

### Contributors

 * Sreekanth

## v0.12.2 (2026-04-16)

 * [b1c2911](https://github.com/numaproj/numaflow-python/commit/b1c29111f66ed8f7399c30d8925289abf0fbbb5f) fix: Avoid event loop starvation if user has tight loops in streaming UDFs (#352)
 * [5830a34](https://github.com/numaproj/numaflow-python/commit/5830a34dc17d89ad6e386c9bbd26786f85f5f6b5) fix: Avoid UDF call in map streaming from starving eventloop (#349)
 * [5c7d07f](https://github.com/numaproj/numaflow-python/commit/5c7d07fa9200503a4fa2cc3365e94ce38c08fac3) feat: Update Sourcer interface for propagating totalPartitions (#343)
 * [f894c01](https://github.com/numaproj/numaflow-python/commit/f894c01173a207a88adfea6b2b3dc8de71369ebc) Tests: Use shared fixtures, increase test coverage (#341)
 * [7a908f2](https://github.com/numaproj/numaflow-python/commit/7a908f2dbdc1696e0d98a074edbbbc73ff63da40) fix: Graceful shutdown for all UDFs (#337)
 * [5b458ad](https://github.com/numaproj/numaflow-python/commit/5b458ad78d7c6d5f0699a9d6f103b17cf2cdac25) fix: Validate message fields before protobuf encoding for better error messages (#333)
 * [b37f25f](https://github.com/numaproj/numaflow-python/commit/b37f25fef9588a736a1e7957e1b61cc228d25f4e) fix: Handle window closes correctly in reducestreamer (#331)
 * [4d33841](https://github.com/numaproj/numaflow-python/commit/4d33841dd99ce33eb6b0334dc734ed28538f7e85) fix: use keyed_window.keys for task lookup in accumulator task manager (#330)
 * [a66cdda](https://github.com/numaproj/numaflow-python/commit/a66cddaabf49c54e38f72846d3e0176ba5723ad7) fix: Clean shutdown for Sink threaded server using threading.Event (#325)
 * [23bc5d0](https://github.com/numaproj/numaflow-python/commit/23bc5d0509c35a630dab676e20157fb257f5558f) fix: Clean shutdown for Sink Async server using asyncio.Event (#323)
 * [a83067c](https://github.com/numaproj/numaflow-python/commit/a83067c54081ba10de1e1f8840fce4a2b4866d99) fix: increase minimum protobuf version to 6.31.1 (#318)

### Contributors

 * Kevin Neal
 * Sreekanth
 * Vaibhav Kant Tiwari

## v0.12.1 (2026-02-11)

 * [255d20b](https://github.com/numaproj/numaflow-python/commit/255d20bbb73bfb5c67b29b75b5ed0f45366107af) fix: add the error to the global result queue (#315)
 * [7a26f15](https://github.com/numaproj/numaflow-python/commit/7a26f15e3e27a1a0ee0f82c12e542b5ef1dddabd) feat: support shutdown_callback argument in XXXAsyncServer (#311)

### Contributors

 * Kazuki Yamamoto
 * Vigith Maurice

## v0.12.0 (2026-02-03)

 * [298a7f1](https://github.com/numaproj/numaflow-python/commit/298a7f1710f350f39442e2587cde681626e2f439) v0.12.0 release (#313)
 * [14e369a](https://github.com/numaproj/numaflow-python/commit/14e369a19807db0f6aa5a4593405559ee433bb06) feat: add metadata support for source transformer (#312)
 * [27ad810](https://github.com/numaproj/numaflow-python/commit/27ad810b7f7298e90487837f1aa98001ceed8d15) fix(typing): pyi, examples, and manifest (#309)
 * [17b2c22](https://github.com/numaproj/numaflow-python/commit/17b2c22c41cd35421d79b296d7ebe3aed7444d6c) feat: metadata propagation (system/user) in pynumaflow-lite (#305)
 * [9b043d4](https://github.com/numaproj/numaflow-python/commit/9b043d4865e452a7f58446172e022ee1bdd89785) fix: Sourcer - Change pending/partitions handlers of Source to async (#301)
 * [eae7222](https://github.com/numaproj/numaflow-python/commit/eae7222f2cc81a2319eed5fac396fa77efa49a44) feat: API documentation site using Github pages (#303)
 * [2ebe47f](https://github.com/numaproj/numaflow-python/commit/2ebe47f6549fb699c17c375d50b7d31bcff95899) feat: Support for on_success sink in pynumaflow (#302)
 * [5500636](https://github.com/numaproj/numaflow-python/commit/550063664b69ec3e5aa7ad8bce27094c32568833) Fix Python 3.14 compatibility issue with uvloop dependency (#300)
 * [5dacaa7](https://github.com/numaproj/numaflow-python/commit/5dacaa74b1f8034e04685f07cca949ebba1939da) feat(example): side-input manifests (#297)
 * [9311f25](https://github.com/numaproj/numaflow-python/commit/9311f25d9c1675a3d9115431268ea60ebfaa3c9f) feat: side-input for pynumaflow-lite (#296)
 * [02e5145](https://github.com/numaproj/numaflow-python/commit/02e5145334341cb59acccc420a762167d783acd8) fix(example): update cron schedule format (#295)
 * [24ce158](https://github.com/numaproj/numaflow-python/commit/24ce158b76a4b40fe0fc41b856fa994ee77626ef) feat: source-transformer for pynumaflow-lite (#293)
 * [62f698b](https://github.com/numaproj/numaflow-python/commit/62f698b40ed0478b5c35fd56b07ab556f086773d) feat(examples): reduce streaming example (#291)
 * [0e2bafe](https://github.com/numaproj/numaflow-python/commit/0e2bafe0f3127182fb2cd7d3e7c685eda144b129) feat: Reduce streaming for pynumaflow_lite (#290)
 * [ee2351d](https://github.com/numaproj/numaflow-python/commit/ee2351d7582312bcb441c1345d32160183472c76) fix(doc): point examples to new location (#288)
 * [c9dccff](https://github.com/numaproj/numaflow-python/commit/c9dccff0d92981c06becbe54b1cf7b2a1c13b4bb) doc: update README for clarity and corrections (#284)
 * [de595ad](https://github.com/numaproj/numaflow-python/commit/de595ad477c2fa32c28c748cda632a44d7249218) feat: source using rust sdk (#283)
 * [d9c9192](https://github.com/numaproj/numaflow-python/commit/d9c9192660bdf19352223385025b6cec810f370e) feat: sink integration for pynumaflow-lite (#281)
 * [c3c3f19](https://github.com/numaproj/numaflow-python/commit/c3c3f19c320347672f9fba7c09bfc31a20d88023) feat: metadata implementation for source, map and sink (#274)
 * [83eeb23](https://github.com/numaproj/numaflow-python/commit/83eeb23c791de5121b1b03cd1717234e2c5a5048) fix: add idleness to stream-sorter example (#280)
 * [fe0bd4e](https://github.com/numaproj/numaflow-python/commit/fe0bd4e3ef70a53e57e88c3020fe02bcb95c0efa) feat(streamsorter): flush on timeout, adjust logging (#279)

### Contributors

 * Martin Thøgersen
 * Sreekanth
 * Vaibhav Kant Tiwari
 * Vigith Maurice
 * shrivardhan

## v0.11.0 (2025-10-20)

 * [96f966e](https://github.com/numaproj/numaflow-python/commit/96f966ec7642f7a5827e282d531145682911ac0d) v0.11.0 release (#275)
 * [792abc5](https://github.com/numaproj/numaflow-python/commit/792abc576d1ca4b22f8e9509230c90947aaf8cbc) feat: Rust SDK based implementation of - accumulator, batchmap, map, mapstream, reduce, session_reduce (#273)
 * [5571d8c](https://github.com/numaproj/numaflow-python/commit/5571d8cfed38f1d873ff585984ab5c0ad5bd38ff) doc: README for numaflow-python project (#259)
 * [5f2c89a](https://github.com/numaproj/numaflow-python/commit/5f2c89a62aa8ab82b4c7ffff7d9d428bdf696270) feat: Nack support for Sources (#252)
 * [c7ca40a](https://github.com/numaproj/numaflow-python/commit/c7ca40abf4d306664c952ec968e5cf1ffcbdfaa6) fix: Function call syntax error (#251)

### Contributors

 * Sreekanth
 * Vigith Maurice

## v0.10.1 (2025-09-16)

 * [bf00b2e](https://github.com/numaproj/numaflow-python/commit/bf00b2e44dce6edfdfaf78466b9e636eebe961e9) feat: parallelized mapstreamer (#242)
 * [b944a5d](https://github.com/numaproj/numaflow-python/commit/b944a5d5883844c0c7bde0714fc85d60aa0c138a) doc: fix async reducer README examples (#244)
 * [4982414](https://github.com/numaproj/numaflow-python/commit/49824144e6b1586f612bad601e47aeb2166963ca) feat: add Accumulator (#237)

### Contributors

 * Martin Thøgersen
 * Sidhant Kohli
 * shrivardhan

## v0.10.0a0 (2025-06-25)


### Contributors


## v0.10.0 (2025-08-04)

 * [4982414](https://github.com/numaproj/numaflow-python/commit/49824144e6b1586f612bad601e47aeb2166963ca) feat: add Accumulator (#237)
 * [3ed02e6](https://github.com/numaproj/numaflow-python/commit/3ed02e671cf6fee55e19ff53ad716a012482456a) feat: add async source transformer (#230)

### Contributors

 * Sidhant Kohli
 * shrivardhan

## v0.9.2 (2025-05-24)

 * [6ccd49e](https://github.com/numaproj/numaflow-python/commit/6ccd49ef09ad11eac9b0bb9a6b0f5517d858bea4) feat: utility function to persist critical error (#222)

### Contributors

 * Adarsh Jain

## v0.9.1 (2025-02-13)


### Contributors


## v0.9.0 (2024-11-08)

 * [f2f7bf6](https://github.com/numaproj/numaflow-python/commit/f2f7bf67ed89d74f51173e907c30abb116bb2cf7) feat: update batchmap and mapstream to use Map proto (#200)
 * [4788627](https://github.com/numaproj/numaflow-python/commit/47886276695753b5c638133096615e8c4ff18380) feat: bi-directional streaming map (#197)
 * [a1d3eb5](https://github.com/numaproj/numaflow-python/commit/a1d3eb5bf5323cd483462a7a4bae981bbade6791) feat: streaming transformer (#196)
 * [ec00728](https://github.com/numaproj/numaflow-python/commit/ec007289a66c3dd4a91871884a5736568896df00) feat: streaming sink (#193)
 * [b1b2d94](https://github.com/numaproj/numaflow-python/commit/b1b2d9496a8928e915920d795ad65fb1ac56d45e) fix: update side-input readme (#194)
 * [7180ce2](https://github.com/numaproj/numaflow-python/commit/7180ce27f9d6a9f79e81c2fd192f88a861dd867f) feat: container-type level version compatibility check (#190)

### Contributors

 * Keran Yang
 * Sidhant Kohli

## v0.8.1 (2025-01-29)


### Contributors


## v0.8.0 (2024-08-19)

 * [921b7c0](https://github.com/numaproj/numaflow-python/commit/921b7c069d726799ccdfc2f3b2ec3a1ebc27669b) feat: batch-map implementation (#177)
 * [61195e5](https://github.com/numaproj/numaflow-python/commit/61195e5a60145c1ebfe7d0a1ab38a652c5512c50) fix: modify Dockerfiles to fix failing image builds (#180)

### Contributors

 * Abdullah Yildirim
 * Sidhant Kohli

## v0.7.3 (2024-06-27)


### Contributors


## v0.7.2 (2024-06-10)

 * [225e8b0](https://github.com/numaproj/numaflow-python/commit/225e8b0cce2cee6a982f2a23d1645066642ef80a) fix: udf type in multiproc source transformer (#171)

### Contributors

 * Sidhant Kohli

## v0.7.1 (2024-05-30)

 * [06a6fdc](https://github.com/numaproj/numaflow-python/commit/06a6fdcf437dda049a04c7d80218d131476547a1) feat: UDF container should crash on exceptions (#160)

### Contributors

 * Sidhant Kohli

## v0.7.0a1 (2024-04-17)

 * [0c2501b](https://github.com/numaproj/numaflow-python/commit/0c2501b5c3677eb736539a6797bfabd1c02259aa) feat: add fallback sink support (#157)
 * [af095a1](https://github.com/numaproj/numaflow-python/commit/af095a1cf31a0da5841d07fee31fb0f1a5d58e47) fix: convert headers to dict before exposing to users (#151)

### Contributors

 * Sidhant Kohli
 * Yashash H L

## v0.7.0a0 (2024-03-26)


### Contributors


## v0.7.0 (2024-05-03)

 * [06a6fdc](https://github.com/numaproj/numaflow-python/commit/06a6fdcf437dda049a04c7d80218d131476547a1) feat: UDF container should crash on exceptions (#160)
 * [0c2501b](https://github.com/numaproj/numaflow-python/commit/0c2501b5c3677eb736539a6797bfabd1c02259aa) feat: add fallback sink support (#157)
 * [af095a1](https://github.com/numaproj/numaflow-python/commit/af095a1cf31a0da5841d07fee31fb0f1a5d58e47) fix: convert headers to dict before exposing to users (#151)
 * [5d99fb8](https://github.com/numaproj/numaflow-python/commit/5d99fb8e4639b4aafdcccb88148e3fd689c6aee8) feat: support headers for message (#138)
 * [04914fa](https://github.com/numaproj/numaflow-python/commit/04914faeda80c8eea9652e4d0de5695ab175faac) fix: readme (#143)
 * [b366e2f](https://github.com/numaproj/numaflow-python/commit/b366e2f82c74a76d7e8542119eb48e594cb7ee6e) feat: implement reduce streaming (#134)
 * [c3f9c60](https://github.com/numaproj/numaflow-python/commit/c3f9c60a4918bb4bd0e37a8d2970e567bd3debcb)  feat: implement update script #102  (#137)
 * [df6afe6](https://github.com/numaproj/numaflow-python/commit/df6afe6a178ff8172757ffd4d612f2965801378d) feat: add support for new reduce proto (#133)
 * [39ec103](https://github.com/numaproj/numaflow-python/commit/39ec103b7a63191c48fa1a0c2f96cbe5db3d270e) feat: class based refactor for SDK (#129)

### Contributors

 * Abdullah Yildirim
 * Sidhant Kohli
 * Vigith Maurice
 * Yashash H L

## v0.6.0 (2023-12-18)

 * [e6e1261](https://github.com/numaproj/numaflow-python/commit/e6e1261881104ddb5b4aac5868745f68c6d2763d) feat: adding partitions for user defined source (#124)
 * [3e3b25f](https://github.com/numaproj/numaflow-python/commit/3e3b25f4096ae0aca5744da0354615eb63e972e6) fix: require event time when dropping messages (#123)

### Contributors

 * Keran Yang
 * Sidhant Kohli

## v0.5.4 (2023-11-21)

 * [2f0d4c4](https://github.com/numaproj/numaflow-python/commit/2f0d4c40a229bfdb4325de968c95768c1ca69827) fix: async source init  (#120)
 * [b24f87d](https://github.com/numaproj/numaflow-python/commit/b24f87d6946379747eaaf182c194be55bf063c7d) fix: typo in async_server.py (#118)

### Contributors

 * Aaron Tolman
 * Sidhant Kohli

## v0.5.3 (2023-10-13)

 * [71c2b52](https://github.com/numaproj/numaflow-python/commit/71c2b52495a994929ad6c950e61b74f4fd622f40) feat: Add User Defined Source support (#114)

### Contributors

 * Sidhant Kohli

## v0.5.2 (2023-09-29)

 * [c04a279](https://github.com/numaproj/numaflow-python/commit/c04a279b7930f79b1b9492ca81df24648b4dd511) fix: multiproc mapper max threads and default numprocess (#112)

### Contributors

 * Avik Basu

## v0.5.1 (2023-09-08)

 * [c5a4695](https://github.com/numaproj/numaflow-python/commit/c5a4695c0cdd571c683e4b6fcdac785300a16952) feat: add side input grpc service  (#107)

### Contributors

 * Sidhant Kohli

## v0.5.0 (2023-09-05)

 * [0be0b48](https://github.com/numaproj/numaflow-python/commit/0be0b486cec372f1577bde31d7ec031c45a321e8) Update flatmap stream sdk version dependency (#99)

### Contributors

 * xdevxy

## v0.4.2 (2023-06-07)

 * [15a6723](https://github.com/numaproj/numaflow-python/commit/15a6723a71070cf9bab583fe2ef0ddb5a800b097) feat!: support len, iter and indexing on udf datatypes (#96)
 * [c441ebe](https://github.com/numaproj/numaflow-python/commit/c441ebedfdd3880619cb6a2cef0889b3b92e6473) feat: introduce `MapStreamFn` for streaming map udf in async sever (#93)
 * [97d7f4e](https://github.com/numaproj/numaflow-python/commit/97d7f4efdcc0ae759df2a3d28b7c22253b4f33b8) fix: update event time filter transformer to use tag (#92)

### Contributors

 * Avik Basu
 * Keran Yang
 * xdevxy

## v0.4.1 (2023-04-24)

 * [ee753f5](https://github.com/numaproj/numaflow-python/commit/ee753f5074d135fd596b8957402f25f68f788bc6) feat: introduce handshake to client and gRPC server (#89)

### Contributors

 * Sidhant Kohli

## v0.4.0 (2023-04-14)

 * [58ff85c](https://github.com/numaproj/numaflow-python/commit/58ff85caad698342aaaf4b71d19720d13251de1c) chore!: remove support for py3.8; add 3.11 (#85)
 * [405c5cd](https://github.com/numaproj/numaflow-python/commit/405c5cd01023bc71370058bca2ab0734aec6b2e5) doc: explain how to use datum metadata. (#78)
 * [d252283](https://github.com/numaproj/numaflow-python/commit/d2522835a3db06aea536e90397da4bb8f4740ba8) feat: introducing tags for conditional forwarding (#76)
 * [786b48e](https://github.com/numaproj/numaflow-python/commit/786b48e06039a238820b29f711f416c9fe0e229a) feat: Add ID and numDelivered fields to Datum in udf (#77)
 * [1849f10](https://github.com/numaproj/numaflow-python/commit/1849f103c3fe53b8c0dd814e3335784efe0ad344) fix: doc typo fix (#75)
 * [d142648](https://github.com/numaproj/numaflow-python/commit/d142648f7cbeb3b816d7b30267bf3a0f4d5c4366) feat: add multiprocessing support for Map  (#73)
 * [acba109](https://github.com/numaproj/numaflow-python/commit/acba1090060a6cffc0071d4d9ff8bb659b225eba) feat: support for multi keys (#72)
 * [6fa43d6](https://github.com/numaproj/numaflow-python/commit/6fa43d6b620daf3f8661bfd732648a0ccd839a0c) fix: stream to stdout stderr based on log level (#69)
 * [f6c914e](https://github.com/numaproj/numaflow-python/commit/f6c914e056b2bb4d3f1bd97888ab44b5fe2055c2) fix: store strong references of task objects  (#66)
 * [3e81304](https://github.com/numaproj/numaflow-python/commit/3e81304e03d15c371e34ff2d188d35d6f0a80bac) refactor: make default constructor private for Message/MessageT (#67)
 * [cd8eac2](https://github.com/numaproj/numaflow-python/commit/cd8eac2a9f6d79f078c81b34948819cc1414d52b) feat: add mapt sdk support (#64)
 * [ea78057](https://github.com/numaproj/numaflow-python/commit/ea78057f02872976ba815280aba6d7f3373919c3) feat: bidirectional streaming for reduce (#55)

### Contributors

 * Avik Basu
 * Keran Yang
 * San Nguyen
 * Sidhant Kohli
 * Vigith Maurice
 * Yashash H L
 * xdevxy

## v0.3.3 (2023-02-14)

 * [f13bc5f](https://github.com/numaproj/numaflow-python/commit/f13bc5fd124c7c8141e37d93399e013771af09ea) feat: reduce stream per window using asyncio (#49)
 * [df9c8c8](https://github.com/numaproj/numaflow-python/commit/df9c8c89d9bfa5f7f934c1f8132cb202bc27e6e2) perf: improve performance by adding slots (#47)

### Contributors

 * Avik Basu
 * ashwinidulams

## v0.3.2 (2022-12-21)

 * [a650aac](https://github.com/numaproj/numaflow-python/commit/a650aacf86b5d18f8f84ba75be2b9adf3e6dacdc) fix: time unit bug/dockerfile/add a guide (#44)

### Contributors

 * Juanlu Yu

## v0.3.1 (2022-12-20)

 * [d33ddd0](https://github.com/numaproj/numaflow-python/commit/d33ddd0ccb6725b711c16f8a744e027767c26c1d) feat: udf reduce (#40)

### Contributors

 * Juanlu Yu

## v0.3.0 (2022-12-15)

 * [e717b1b](https://github.com/numaproj/numaflow-python/commit/e717b1ba5ecda7fde218177d2f78fa550cd8305f) feat: udsink gRPC stream (#34)
 * [ad55710](https://github.com/numaproj/numaflow-python/commit/ad5571052b3857377d7b920c6fe0bf89fdb76c58) fix: .flake8 file (#35)

### Contributors

 * Avik Basu
 * Juanlu Yu

## v0.2.6 (2022-11-22)

 * [0fbecc1](https://github.com/numaproj/numaflow-python/commit/0fbecc13a2ae48636d5454664b072534b02160a0) feat: introduces sync gRPC server  (#27)
 * [b6a4bc0](https://github.com/numaproj/numaflow-python/commit/b6a4bc009035d52dd177079808c708b925fcfc3f) feat: add support to configure max message size (#23)

### Contributors

 * Avik Basu
 * Juanlu Yu

## v0.2.5 (2022-10-31)

 * [97b410e](https://github.com/numaproj/numaflow-python/commit/97b410ecc09a52ca668e1c265f4b73822151ba49) fix: catch exception in udf and udsink (#18)

### Contributors

 * Avik Basu

## v0.2.4 (2022-09-29)

 * [3559e15](https://github.com/numaproj/numaflow-python/commit/3559e15622e0cbb7d16140f7bba5101791f323bf) update function socket (#12)

### Contributors

 * shrivardhan

## v0.2.3 (2022-09-30)

 * [dd861c0](https://github.com/numaproj/numaflow-python/commit/dd861c060bdd0c103a00b94e1544569cf46f9591) doc: update UDSink (#10)

### Contributors

 * Vigith Maurice

## v0.2.2 (2022-09-21)

 * [fd88178](https://github.com/numaproj/numaflow-python/commit/fd881788667bbf99b8592b5d6b29df7426697f58) fix: unix domain socket path and examples (#6)

### Contributors

 * Juanlu Yu

## v0.2.1 (2022-09-19)

 * [043e109](https://github.com/numaproj/numaflow-python/commit/043e1091f65edf6eecef6acc63b079294db5f2c1) feat: udsink gRPC (#5)

### Contributors

 * Juanlu Yu

## v0.2.0 (2022-09-16)

 * [496543c](https://github.com/numaproj/numaflow-python/commit/496543c787eb447d8c28b5ee881669a01e0bdab4) feature: gRPC (#4)

### Contributors

 * Chrome

