#!/usr/bin/env bash
# Run the candidate's build and live-test jobs inside the GitLab job container.
set -euo pipefail
language=${1:?workflow required}
case "$language" in js|python|php|cs|java|go-app|rust) ;; *) exit 2 ;; esac
if [[ -S /var/run/docker.sock || -S /run/containerd/containerd.sock ]]; then
  echo 'This lane requires a Docker executor without a host daemon socket.' >&2
  exit 1
fi
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
mkdir -p "$scratch/home" "$scratch/artifacts" "$scratch/tools"
archive="$scratch/act.tar.gz"
curl --fail --location --retry 3 --silent --show-error https://github.com/nektos/act/releases/download/v0.2.99/act_Linux_x86_64.tar.gz -o "$archive"
echo "244abf6b011257ae959be907d618a8243863991020190c9107e151b545e32cdd  $archive" | sha256sum -c -
tar -xzf "$archive" -C "$scratch/tools" act
# Keep GitLab checkout credentials and runner configuration outside the workflow checkout.
git init -q -b main "$scratch/source"
git -C "$scratch/source" fetch -q --no-tags --depth=2 "$PWD" HEAD
git -C "$scratch/source" checkout -q -B main FETCH_HEAD
git -C "$scratch/source" remote add origin https://github.com/bytechainx/ccxt.git
kind=${CCXT_EVENT:-push}
ref=refs/heads/main
if [[ $kind == pull_request ]]; then ref="refs/pull/${CCXT_PR_NUMBER:?}/merge"; fi
node - "$scratch/event.json" "$kind" "$ref" <<'NODE'
const fs = require('node:fs');
const {execFileSync} = require('node:child_process');
const git = (...args) => execFileSync('git', args, {encoding:'utf8'}).trim();
const [file, kind, ref] = process.argv.slice(2);
const sha = git('rev-parse','HEAD');
const event = {ref, after: sha, repository:{full_name:'bytechainx/ccxt', default_branch:'main'}};
if (kind === 'pull_request') {
  const number = Number(process.env.CCXT_PR_NUMBER);
  event.number = number;
  event.action = 'synchronize';
  event.pull_request = {number, merge_commit_sha: sha, head: {sha: git('rev-parse','HEAD^2'), ref:`pr-${number}`}, base: {sha:git('rev-parse','HEAD^1'), ref:process.env.CCXT_BASE_BRANCH || 'main'}};
} else {
  event.head_commit = {id:sha, message:git('log','-1','--format=%B')};
}
fs.writeFileSync(file, JSON.stringify(event));
NODE
cd "$scratch/source"
workflow=".github/workflows/$language.yml"
if [[ $language == php ]]; then
  # The upstream fork assumes PHP is preinstalled on its self-hosted build runner.
  workflow="$scratch/php.yml"
  yq '(.jobs.build.steps[] | select(.uses == "shivammathur/setup-php@v2")) |= del(.if)' .github/workflows/php.yml > "$workflow"
fi
if [[ $language == go-app ]]; then
  curl --fail --location --retry 3 --silent --show-error https://go.dev/dl/go1.25.14.linux-amd64.tar.gz -o "$scratch/go.tar.gz"
  echo "a21ae5633a269bcd7e90cf767e48225633795e99d831742cbf3397064fee7712  $scratch/go.tar.gz" | sha256sum -c -
  tar -xzf "$scratch/go.tar.gz" -C "$scratch/tools"
  export PATH="$scratch/tools/go/bin:$PATH"
fi
platforms=()
for label in self-hosted linux x64 javascript python php csharp java go rust ubuntu-latest; do
  platforms+=(-P "$label=-self-hosted")
done
# act passes its configured port to upload/download actions, so port 0 cannot be used.
# Ask the kernel for a free loopback port on runners sharing a network namespace.
artifact_port=$(node -e 'const s=require("node:net").createServer(); s.listen(0,"127.0.0.1",()=>{console.log(s.address().port);s.close()})')
# Host mode here means the disposable job container. Artifacts stay local between build and live-tests.
env -i PATH="$PATH" HOME="$scratch/home" LANG=C.UTF-8 \
  "$scratch/tools/act" "$kind" "${platforms[@]}" --defaultbranch main \
  --container-daemon-socket=- --container-options-policy=restrict \
  --env-file=/dev/null --secret-file=/dev/null --var-file=/dev/null \
  --cache-server-addr=127.0.0.1 --artifact-server-addr=127.0.0.1 \
  --artifact-server-port="$artifact_port" --artifact-server-path="$scratch/artifacts" --eventpath="$scratch/event.json" \
  --env ImageOS=ubuntu22 --workflows="$workflow"
