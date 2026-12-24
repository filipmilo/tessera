# Changelog

## [0.4.0](https://github.com/filipmilo/tessera/compare/v0.3.0...v0.4.0) (2026-12-24)


### Features

* download magnets and choose a desktop target and folder ([#20](https://github.com/filipmilo/tessera/issues/20)) ([960b9bf](https://github.com/filipmilo/tessera/commit/960b9bf29dba65f96c36d8ddf96da17119c3dd30))


### Bug Fixes

* ignore a request for a piece that is already being fetched ([7d3418e](https://github.com/filipmilo/tessera/commit/7d3418ee7105c05f2567deadd4b40ce318f5b765))
* keep peer streams in sync and survive malformed messages ([2dddb87](https://github.com/filipmilo/tessera/commit/2dddb87e7c7132924b3f42eeb26e605c3c161fa7))
* keep peer streams in sync and survive malformed messages ([3f1427f](https://github.com/filipmilo/tessera/commit/3f1427f790b21573890e094ee9758875c594734e))
* report a download as completed when stop arrives during its final write ([c5bff17](https://github.com/filipmilo/tessera/commit/c5bff174c8d7cf0440de7c4f1fa01ab04953bae4))
* wait for a finishing download before reopening it ([d0fbcfa](https://github.com/filipmilo/tessera/commit/d0fbcfa7725f04b5d77ecc06750f27cb037e38cc))
* wait for a finishing download before reopening it ([3762816](https://github.com/filipmilo/tessera/commit/376281690ab085898c312445edb2bbf7cc9a77fa))


### Performance Improvements

* bound end-game memory ([dfbc46f](https://github.com/filipmilo/tessera/commit/dfbc46fab5ce09b80dd664a037d21bf01dd70e5c))
* bound end-game memory ([aaca244](https://github.com/filipmilo/tessera/commit/aaca244f03c6e50d98f5e155d9240a3b682c60e1))
* keep disk work off the download loop ([ccaa927](https://github.com/filipmilo/tessera/commit/ccaa9276cf05e93423c1445960ce008bca25f210))
* keep every peer's request queue full ([3c8317b](https://github.com/filipmilo/tessera/commit/3c8317b572bbe5f13b4085c567d259704feb549e))
* keep every peer's request queue full ([5a58c09](https://github.com/filipmilo/tessera/commit/5a58c094889d7764dc3854663e89227e1c8a72e0))
* keep peer and piece bookkeeping in bitfields ([c3ef845](https://github.com/filipmilo/tessera/commit/c3ef84558ba10e73a95506d638c1dd90bf7124c6))
* keep peer and piece bookkeeping in bitfields ([184b6d6](https://github.com/filipmilo/tessera/commit/184b6d60005322d9a016540996fad2d967f72efa))
* keep piece writes and checkpoints off the download loop ([82a0cad](https://github.com/filipmilo/tessera/commit/82a0cad83c123652a98651ed9caa8240f514c167))

## [0.3.0](https://github.com/filipmilo/tessera/compare/v0.2.0...v0.3.0) (2026-12-18)


### Features

* launch downloads locally or over SSH from the CLI and Linux desktop ([#14](https://github.com/filipmilo/tessera/issues/14)) ([77a7c21](https://github.com/filipmilo/tessera/commit/77a7c214358cdccbbb545f12ad2bb951dccfe8ca))
* support multi-tracker announce lists ([#16](https://github.com/filipmilo/tessera/issues/16)) ([de10806](https://github.com/filipmilo/tessera/commit/de1080641a7c7d7f2b8f340ef2649f53a85d62e4))


### Bug Fixes

* keep existing query parameters in tracker URLs ([#17](https://github.com/filipmilo/tessera/issues/17)) ([ab78cd9](https://github.com/filipmilo/tessera/commit/ab78cd91d1200f8386fd030153b9a1e4995f47ad))
* keep tracker failover working with malformed URLs and peer lists ([#19](https://github.com/filipmilo/tessera/issues/19)) ([6c39699](https://github.com/filipmilo/tessera/commit/6c3969903d5016f52dd088121ce32a9f7304c882))

## [0.2.0](https://github.com/filipmilo/bittorrent-protocol/compare/v0.1.0...v0.2.0) (2026-12-16)


### Features

* attach the TUI to a running download ([#8](https://github.com/filipmilo/bittorrent-protocol/issues/8)) ([8506d97](https://github.com/filipmilo/bittorrent-protocol/commit/8506d9765beea90cf2d99ee00540d616ccced6e3))
* CLI with download subcommand ([#4](https://github.com/filipmilo/bittorrent-protocol/issues/4)) ([298928f](https://github.com/filipmilo/bittorrent-protocol/commit/298928f0c5f3b1bc89cea30bea45286644d78570))
* headless mode and status command ([#7](https://github.com/filipmilo/bittorrent-protocol/issues/7)) ([1880b6a](https://github.com/filipmilo/bittorrent-protocol/commit/1880b6ace095dafb2d13aba43fb5e82555dd7464))
* multi-file torrents ([#5](https://github.com/filipmilo/bittorrent-protocol/issues/5)) ([6704cc9](https://github.com/filipmilo/bittorrent-protocol/commit/6704cc9392da35aac891548fa3f90f0ad02c2ba9))
* persistent progress and resume ([#6](https://github.com/filipmilo/bittorrent-protocol/issues/6)) ([e54dfb7](https://github.com/filipmilo/bittorrent-protocol/commit/e54dfb73d73c65d9ea98027587cb1c3f302cf75a))


### Bug Fixes

* preserve verified progress across interrupted rechecks and failed checkpoints ([#10](https://github.com/filipmilo/bittorrent-protocol/issues/10)) ([4fc032d](https://github.com/filipmilo/bittorrent-protocol/commit/4fc032d3135f77ac9dd311ef2fb1b7a99a8f42bf))
