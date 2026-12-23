// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Builds the browser code of the "explore" plugin (Discover Traces) in an
// OpenSearch Dashboards clone, and copies it to explore-bundle/ next to this
// script, where dashboards.Dockerfile takes it from.
//
// Usage: node build-explore-bundle.js <clone> [themes, comma separated]
//
// The repository's own build script can't do this with "--filter explore": the
// optimizer then doesn't know the other plugins' bundles, copies their code into
// this one, and fails. Here, the other bundles are passed as references, as in a
// full build, so that the result fits the bundles of the official image.
const fs = require('fs');
const path = require('path');
const { createRequire } = require('module');

if (!process.argv[2]) {
  console.error('Usage: node build-explore-bundle.js <OpenSearch Dashboards clone> [themes]');
  process.exit(1);
}
const root = path.resolve(process.argv[2]);
const themes = process.argv[3] ? process.argv[3].split(',') : '*';
const built = path.join(root, 'src/plugins/explore/target/public');
const copy = path.join(__dirname, 'explore-bundle');

const osdRequire = createRequire(path.join(root, 'package.json'));
osdRequire('./src/setup_node_env');
const { OptimizerConfig, runOptimizer, logOptimizerState } = osdRequire('@osd/optimizer');
const { ToolingLog } = osdRequire('@osd/dev-utils');

// Without a cache: a cached build once contained an old version of a changed file.
const options = { repoRoot: root, dist: true, cache: false, themes, includeCoreBundle: true };
const bundleRefs = OptimizerConfig.create(options)
  .bundles.filter((bundle) => bundle.id !== 'explore')
  .flatMap((bundle) =>
    bundle.publicDirNames.map((entry) => ({
      bundleId: bundle.id,
      contextDir: bundle.contextDir,
      contextPrefix: path.resolve(bundle.contextDir) + path.sep,
      entry,
      exportId: `${bundle.type}/${bundle.id}/${entry}`,
    }))
  );
const config = OptimizerConfig.create({ ...options, filter: ['explore'], bundleRefs });
const log = new ToolingLog({ level: 'info', writeTo: process.stdout });
runOptimizer(config)
  .pipe(logOptimizerState(log, config))
  .subscribe({
    error: (error) => {
      console.error(error);
      process.exit(1);
    },
    complete: () => {
      fs.rmSync(copy, { recursive: true, force: true });
      fs.cpSync(built, copy, { recursive: true });
      console.log(`copied the bundle to ${copy}`);
    },
  });
