#!/usr/bin/env bash
# The license files of every third-party module compiled into agentrelay, for the release
# archives: MIT, BSD and Apache-2.0 ask that the notice goes with the binary. GoReleaser runs this
# before the builds (.goreleaser.yaml); a module without a license file fails the release.
#
# usage: scripts/third-party-licenses.sh OUT_DIR   (OUT_DIR must not exist yet)
set -euo pipefail

out=${1:?usage: $0 OUT_DIR}
[ ! -e "$out" ] || { echo "third-party-licenses: $out exists" >&2; exit 1; }
mkdir -p "$out"

# The module set differs a little by platform (golang.org/x/sys); take the union.
for target in linux/amd64 darwin/arm64 windows/amd64; do
  GOOS=${target%/*} GOARCH=${target#*/} go list -deps \
    -f '{{with .Module}}{{if not .Main}}{{.Path}}@{{.Version}} {{.Dir}}{{end}}{{end}}' ./cmd/agentrelay
done | sort -u | while read -r module dir; do
  path=${module%@*}
  found=0
  mkdir -p "$out/$path"
  for file in "$dir"/*; do
    case "$(basename "$file" | tr '[:upper:]' '[:lower:]')" in
      license* | licence* | copying* | notice*)
        cp "$file" "$out/$path/"
        found=1
        ;;
    esac
  done
  [ "$found" = 1 ] || { echo "third-party-licenses: no license file in $module ($dir)" >&2; exit 1; }
  echo "$module" >> "$out/MODULES.txt"
done
echo "third-party-licenses: $(wc -l < "$out/MODULES.txt" | tr -d ' ') modules in $out"
