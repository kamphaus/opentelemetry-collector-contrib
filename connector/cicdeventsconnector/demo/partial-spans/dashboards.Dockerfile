# OpenSearch Dashboards for the demo. The build target selects the variant:
# "patched" with the patched Discover Traces, or "stock" as released.

FROM opensearchproject/opensearch-dashboards:3.10.0 AS stock

FROM stock AS patched
# The patch only changes code that runs in the browser, so replacing the
# plugin's bundle is enough.
RUN rm -r src/plugins/explore/target/public
# Built by build-explore-bundle.js. If the build stops here because
# "/explore-bundle" is not found, run that script first (see README.md).
COPY explore-bundle src/plugins/explore/target/public
