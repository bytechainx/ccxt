# Sourced by the job before testing a GitHub commit with the GitLab CI files from its control ref.
set -euo pipefail
CCXT_CI_TOOLS=$(mktemp -d)
export CCXT_CI_TOOLS
cp .gitlab/ci/language.sh "$CCXT_CI_TOOLS/"
export CCXT_EVENT=push
if [[ -n ${CCXT_SOURCE_REF:-} || -n ${CCXT_SOURCE_SHA:-} ]]; then
  [[ $CCXT_SOURCE_SHA =~ ^[0-9a-f]{40}$ ]] || exit 2
  if [[ $CCXT_SOURCE_REF =~ ^refs/pull/([1-9][0-9]*)/merge$ ]]; then
    export CCXT_PR_NUMBER=${BASH_REMATCH[1]} CCXT_EVENT=pull_request
  elif [[ $CCXT_SOURCE_REF != refs/heads/main ]]; then
    exit 2
  fi
  git -c credential.helper= fetch --no-tags --depth=2 https://github.com/bytechainx/ccxt.git "$CCXT_SOURCE_REF"
  actual=$(git rev-parse FETCH_HEAD)
  if [[ $actual != "$CCXT_SOURCE_SHA" ]]; then
    echo "Source ref changed before checkout ($actual). A new pipeline is required." >&2
    exit 1
  fi
  git checkout -q --detach "$actual"
fi
