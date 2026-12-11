# Changelog

## [1.9.0](https://github.com/equinor/dsis-python-client/compare/v1.8.2...v1.9.0) (2026-12-11)


### Features

* count func from dsis ([#112](https://github.com/equinor/dsis-python-client/issues/112)) ([5f05af8](https://github.com/equinor/dsis-python-client/commit/5f05af845179c32ce1b1de848db266161b953a51))

## [1.8.2](https://github.com/equinor/dsis-python-client/compare/v1.8.1...v1.8.2) (2026-11-16)


### Dependencies

* bump databricks/setup-… ([424419b](https://github.com/equinor/dsis-python-client/commit/424419b4136f3d98c579ba46d2c039108ef6fc51))

## [1.8.1](https://github.com/equinor/dsis-python-client/compare/v1.8.0...v1.8.1) (2026-10-12)


### Bug Fixes

* require dsis-schemas&gt;=0.0.11, fix complex-type field handling, and switch to Pyrefly ([#107](https://github.com/equinor/dsis-python-client/issues/107)) ([bed5fb6](https://github.com/equinor/dsis-python-client/commit/bed5fb6ce77b2dcc599475f48b54a49792e15fc7))

## [1.8.0](https://github.com/equinor/dsis-python-client/compare/v1.7.0...v1.8.0) (2026-06-29)


### Features

* enhance error handling for API requests and improve logging messages ([#100](https://github.com/equinor/dsis-python-client/issues/100)) ([21b581f](https://github.com/equinor/dsis-python-client/commit/21b581f1f17544f9fc1b8d7d4706ae3b21fbb19e))

## [1.7.0](https://github.com/equinor/dsis-python-client/compare/v1.6.1...v1.7.0) (2026-04-15)


### Features

* **auth:** expose timeout configuration for token requests ([#87](https://github.com/equinor/dsis-python-client/issues/87)) ([9370b00](https://github.com/equinor/dsis-python-client/commit/9370b00b6ed8279711326bee3e1312c84453be28))
* **bulk-data:** accept OData media links for bulk downloads ([#92](https://github.com/equinor/dsis-python-client/issues/92)) ([6dec88b](https://github.com/equinor/dsis-python-client/commit/6dec88bc836b0e1852a11a4ba27b9fb08c42d278))


### Documentation

* fix dependency name for DSIS models library ([#81](https://github.com/equinor/dsis-python-client/issues/81)) ([ccf6e8f](https://github.com/equinor/dsis-python-client/commit/ccf6e8fe61ae4039460c82d3754996e2fd55d6ae))

## [1.6.1](https://github.com/equinor/dsis-python-client/compare/v1.6.0...v1.6.1) (2026-04-09)


### Bug Fixes

* timeout to catch it if individual chunks fail on individual bytes ([#88](https://github.com/equinor/dsis-python-client/issues/88)) ([defe282](https://github.com/equinor/dsis-python-client/commit/defe282471c4746255af0234dafd3b3925b1ffe8))

## [1.6.0](https://github.com/equinor/dsis-python-client/compare/v1.5.0...v1.6.0) (2026-03-13)


### Features

* retry logic on chunks stream requests ([#83](https://github.com/equinor/dsis-python-client/issues/83)) ([c8f7e39](https://github.com/equinor/dsis-python-client/commit/c8f7e39e7df903584977db9f8807d0960a72e80d))

## [1.5.0](https://github.com/equinor/dsis-python-client/compare/v1.4.0...v1.5.0) (2026-03-03)


### Features

* add optional timeout parameter to API request methods ([#79](https://github.com/equinor/dsis-python-client/issues/79)) ([c80f1b9](https://github.com/equinor/dsis-python-client/commit/c80f1b9e8fe83cf5269cf83d8948db802b1ebed5))

## [1.4.0](https://github.com/equinor/dsis-python-client/compare/v1.3.0...v1.4.0) (2026-02-17)


### Features

* add example notebook for fetching polygons ([#66](https://github.com/equinor/dsis-python-client/issues/66)) ([fc9ba29](https://github.com/equinor/dsis-python-client/commit/fc9ba29547c0b9f0f9218a975bd57833ea72158a))
* **mkdocs:** add mkdocs-jupyter plugin for rendering notebooks ([#72](https://github.com/equinor/dsis-python-client/issues/72)) ([c8c3d53](https://github.com/equinor/dsis-python-client/commit/c8c3d53f1be1e2c6fed7ccd8794c0e9441270b31))
* refactor bulk data query ([#70](https://github.com/equinor/dsis-python-client/issues/70)) ([8e68a63](https://github.com/equinor/dsis-python-client/commit/8e68a63372f4993069e67767eb4911acdcea5846))
* simplify README documentation and enhance quick start instructions ([#68](https://github.com/equinor/dsis-python-client/issues/68)) ([c74324a](https://github.com/equinor/dsis-python-client/commit/c74324a8c2512ecf5f9f8366cdee1a96b5ffba10))

## [1.3.0](https://github.com/equinor/dsis-python-client/compare/v1.2.0...v1.3.0) (2026-02-11)


### Features

* eagerly acquire authentication tokens to prevent cold-start errors ([#65](https://github.com/equinor/dsis-python-client/issues/65)) ([41568d0](https://github.com/equinor/dsis-python-client/commit/41568d0fa9654821c01e30910c414df08c0eac13))
* update query handling to require model_name and model_version parameters ([#55](https://github.com/equinor/dsis-python-client/issues/55)) ([59c4bcf](https://github.com/equinor/dsis-python-client/commit/59c4bcf9e75a7e53a527c4dda79f5461a7956b7a))

## [1.2.0](https://github.com/equinor/dsis-python-client/compare/v1.1.0...v1.2.0) (2026-02-04)


### Features

* implement retry logic for HTTP requests on token expiry ([#61](https://github.com/equinor/dsis-python-client/issues/61)) ([1c4ff14](https://github.com/equinor/dsis-python-client/commit/1c4ff147e43d534dea91b40d19867e4b4531595c))

## [1.1.0](https://github.com/equinor/dsis-python-client/compare/v1.0.0...v1.1.0) (2026-01-13)


### Features

* enhance pagination handling with fallback for JSON parsing errors ([#52](https://github.com/equinor/dsis-python-client/issues/52)) ([00b4a48](https://github.com/equinor/dsis-python-client/commit/00b4a4850bf255ba2e286ffcbb794650263dbedb))

## [1.0.0](https://github.com/equinor/dsis-python-client/compare/v0.5.0...v1.0.0) (2025-12-23)


### ⚠ BREAKING CHANGES

* **dsis:** rename 'field' parameter to 'project' across API, docs and tests ([#49](https://github.com/equinor/dsis-python-client/issues/49))

### Features

* fix types to follow mypy standards ([#46](https://github.com/equinor/dsis-python-client/issues/46)) ([b7f1889](https://github.com/equinor/dsis-python-client/commit/b7f18898a1f3869ee69f5aea0f5edaf7e1d6cb10))


### Code Refactoring

* **dsis:** rename 'field' parameter to 'project' across API, docs and tests ([#49](https://github.com/equinor/dsis-python-client/issues/49)) ([d3791e6](https://github.com/equinor/dsis-python-client/commit/d3791e60db7a0a2a63a5f1734ec9470dfca974f2))

## [0.5.0](https://github.com/equinor/dsis-python-client/compare/v0.4.1...v0.5.0) (2025-12-10)


### Features

* support ptotobuf in dsis client ([#39](https://github.com/equinor/dsis-python-client/issues/39)) ([1be337a](https://github.com/equinor/dsis-python-client/commit/1be337ab8c43322aa29e55c202500d7b237dd28c))

## [0.4.1](https://github.com/equinor/dsis-python-client/compare/v0.4.0...v0.4.1) (2025-11-13)


### Bug Fixes

* update required Python version to 3.11 in pyproject.toml ([#34](https://github.com/equinor/dsis-python-client/issues/34)) ([d325265](https://github.com/equinor/dsis-python-client/commit/d3252658240d9033d21bf8b1f35b49ba3c412012))

## [0.4.0](https://github.com/equinor/dsis-python-client/compare/v0.3.0...v0.4.0) (2025-11-12)


### Features

* make json format optional in stead of a forced default ([#32](https://github.com/equinor/dsis-python-client/issues/32)) ([735f490](https://github.com/equinor/dsis-python-client/commit/735f490ffa64e0985068b79ecb8f709296cbce00))

## [0.3.0](https://github.com/equinor/dsis-python-client/compare/v0.2.1...v0.3.0) (2025-11-10)


### Features

* add automatic pagination support to DSIS API client ([#29](https://github.com/equinor/dsis-python-client/issues/29)) ([c4e5766](https://github.com/equinor/dsis-python-client/commit/c4e5766e7cb22cee2f5deea4a64ec67c9bfcf725)), closes [#28](https://github.com/equinor/dsis-python-client/issues/28)

## [0.2.1](https://github.com/equinor/dsis-python-client/compare/v0.2.0...v0.2.1) (2025-11-04)


### Bug Fixes

* correct the full form for DSIS in readme ([#22](https://github.com/equinor/dsis-python-client/issues/22)) ([011a5f6](https://github.com/equinor/dsis-python-client/commit/011a5f6140506be8f578beece9cb783f6640d154))

## [0.2.0](https://github.com/equinor/dsis-python-client/compare/v0.1.4...v0.2.0) (2025-11-04)


### Features

* dsis client setup and query builder ([#21](https://github.com/equinor/dsis-python-client/issues/21)) ([7342725](https://github.com/equinor/dsis-python-client/commit/73427254e2288a76e5f3d000cd86445639e949cc))
* Implement query builder for DSIS OData API ([7342725](https://github.com/equinor/dsis-python-client/commit/73427254e2288a76e5f3d000cd86445639e949cc))


### Documentation

* add changelog tab ([#14](https://github.com/equinor/dsis-python-client/issues/14)) ([0c23e6d](https://github.com/equinor/dsis-python-client/commit/0c23e6d3cb3d10f2ef928775b4879215690c661e))
* add home page ([#17](https://github.com/equinor/dsis-python-client/issues/17)) ([1638ce6](https://github.com/equinor/dsis-python-client/commit/1638ce6d4792a59c5f317d9a231c3a7bd2b9aad8))

## [0.1.4](https://github.com/equinor/dsis-python-client/compare/v0.1.3...v0.1.4) (2025-10-15)


### Documentation

* add absolute links for contributing guidelines and license ([d1b11ad](https://github.com/equinor/dsis-python-client/commit/d1b11adfbe850264346cbe6591d1157c8496e2ca))


### Continuous Integration

* build using reusable workflow ([56b2dfb](https://github.com/equinor/dsis-python-client/commit/56b2dfbe6b35513e66beef0a0fc6990a12251f93))

## [0.1.3](https://github.com/equinor/dsis-python-client/compare/v0.1.2...v0.1.3) (2025-10-15)


### Continuous Integration

* run publish to PyPI from caller workflow ([d65e88b](https://github.com/equinor/dsis-python-client/commit/d65e88b19a654e429597d784f0fa78c280e873fc))

## [0.1.2](https://github.com/equinor/dsis-python-client/compare/v0.1.1...v0.1.2) (2025-10-14)


### Continuous Integration

* publish to PyPI on workflow call ([945cce6](https://github.com/equinor/dsis-python-client/commit/945cce6ec6b5587b095a28f605395a86d3657dd9))

## [0.1.1](https://github.com/equinor/dsis-python-client/compare/v0.1.0...v0.1.1) (2025-10-14)


### Miscellaneous Chores

* trigger release ([3544d96](https://github.com/equinor/dsis-python-client/commit/3544d96cb3e0c43506e52c1a3df184f41128f481))

## 0.1.0 (2025-10-14)


### Documentation

* add code of conduct ([77f7dad](https://github.com/equinor/dsis-python-client/commit/77f7dad7d53706f7dc11f2c2833ac7053237ae82))
* add contributing guidelines ([044d116](https://github.com/equinor/dsis-python-client/commit/044d116d9b1835e20aa385bf77d710109e877ea9))
* add initial MkDocs files ([b164722](https://github.com/equinor/dsis-python-client/commit/b164722dd9b9ce25710cdc7e6ac78e3c98aaf814))
* add installation instructions ([e5df746](https://github.com/equinor/dsis-python-client/commit/e5df746cd64c2ddee3c5b88f5672b543016057b7))
* add license section in README ([b62b248](https://github.com/equinor/dsis-python-client/commit/b62b2488f57ced515bd2e1034836132d5e921951))
* add security policy ([ce7066c](https://github.com/equinor/dsis-python-client/commit/ce7066c3872622a062644e18e44f54570897ad3f))
