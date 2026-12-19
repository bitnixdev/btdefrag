{jq}: {
  # Give every invocation its own reports. Cargo runs the independent
  # scenarios in parallel and targeted cargo tests need no report directory.
  before = ''
    spock fmt --check spec
    spock lint spec
    BTDEFRAG_SPOCK_REPORTS=$(mktemp -d)
    export BTDEFRAG_SPOCK_REPORTS
    if ! spock check spec --exact --no-cache --json > "$BTDEFRAG_SPOCK_REPORTS/models"; then
      ${jq}/bin/jq -c 'select(.passed != true)' "$BTDEFRAG_SPOCK_REPORTS/models" >&2
      exit 1
    fi
  '';

  # A single trace cannot cover mutually exclusive terminal branches. Use
  # Spock's JSON reports to check the union of the real runs for each model.
  after = ''
    ${jq}/bin/jq -ser \
      --slurpfile models "$BTDEFRAG_SPOCK_REPORTS/models" \
      --slurpfile drivers "$BTDEFRAG_SPOCK_REPORTS/drivers" \
      -f ${./spock-coverage.jq} "$BTDEFRAG_SPOCK_REPORTS"/trace-*
  '';
}
